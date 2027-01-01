//! What applications can do with streams and tables, without Kafka.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

use kafstream::testing::TestDriver;
use kafstream::{Json, Key, OnError, Record, State, Store, Timestamp, Topic, Topology};
use serde::{Deserialize, Serialize};

const WORDS: Topic<String, String> = Topic::new("words");
const OUT: Topic<String, String> = Topic::new("out");
const NUMBERS: Topic<String, u64> = Topic::new("numbers");

fn pairs<V: From<&'static str>>(of: &[(&str, &'static str)]) -> Vec<(String, V)> {
    of.iter()
        .map(|(k, v)| (k.to_string(), (*v).into()))
        .collect()
}

#[test]
fn stateless_operators() {
    let t = Topology::new("app");
    t.stream(WORDS)
        .filter(|w| !w.is_empty())
        .flat_map(|w| w.split(' ').map(str::to_string).collect::<Vec<_>>())
        .filter_map(|w| w.strip_prefix('+').map(str::to_string))
        .map(|w| w.to_uppercase())
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send(WORDS, "k", "+a b +c");
    app.send(WORDS, "k", "");
    assert_eq!(app.received(OUT), pairs(&[("k", "A"), ("k", "C")]));
    app.send(WORDS, "l", "+d");
    assert_eq!(app.received(OUT), pairs(&[("l", "D")]));
}

#[test]
fn what_comes_before_a_clone_runs_once() {
    let runs = Arc::new(AtomicU32::new(0));
    let counter = runs.clone();
    let t = Topology::new("app");
    let words = t.stream(WORDS).inspect(move |_| {
        counter.fetch_add(1, Relaxed);
    });
    words.clone().map(|w| w + "1").to(OUT);
    words.clone().map(|w| w + "2").to(OUT);
    words.count("counts").to(NUMBERS);
    let mut app = TestDriver::new(t);
    app.send(WORDS, "k", "x");
    assert_eq!(app.received(OUT), pairs(&[("k", "x1"), ("k", "x2")]));
    assert_eq!(app.received(NUMBERS), [("k".to_string(), 1)]);
    assert_eq!(runs.load(Relaxed), 1);
}

#[derive(Key, Debug, Clone, PartialEq)]
struct Letter(u32);

#[test]
fn repartition_by_moves_records_to_a_new_key() {
    const LETTERS: Topic<Letter, u64> = Topic::new("letters");
    const COUNTS: Store<Letter, u64> = Store::new("counts");
    let t = Topology::new("app");
    t.stream(WORDS)
        .repartition_by("by-letter", |w| {
            Letter(w.chars().next().unwrap_or('-').into())
        })
        .count(COUNTS)
        .to(LETTERS);
    let mut app = TestDriver::new(t);
    for (key, word) in [("1", "apple"), ("2", "avocado"), ("1", "banana")] {
        app.send(WORDS, key, word);
    }
    assert_eq!(app.received(LETTERS), [(Letter(97), 2), (Letter(98), 1)]);
    assert_eq!(app.state(COUNTS, Letter(97)), Some(2));
    assert_eq!(app.state(COUNTS, Letter(99)), None);
}

/// Without a topic in between. The step before has its state by the old key.
#[test]
fn a_topic_can_have_another_key_than_the_stream() {
    const LETTERS: Topic<Letter, u64> = Topic::new("letters");
    let t = Topology::new("app");
    let counts = t.stream(WORDS).count("counts").changes();
    counts
        .clone()
        .to(LETTERS.with_key(|n| Letter(if n % 2 == 0 { 0 } else { 1 })));
    counts.to(NUMBERS);
    let mut app = TestDriver::new(t);
    for key in ["a", "b", "a"] {
        app.send(WORDS, key, "x");
    }
    let letters = [(Letter(1), 1), (Letter(1), 1), (Letter(0), 2)];
    assert_eq!(app.received(LETTERS), letters);
    // The others still have the old one.
    let numbers = [("a", 1), ("b", 1), ("a", 2)].map(|(k, n)| (k.to_string(), n));
    assert_eq!(app.received(NUMBERS), numbers);
}

#[test]
fn a_table_sends_once_per_checkpoint_or_every_change() {
    const EVERY: Topic<String, u64> = Topic::new("every");
    let t = Topology::new("app");
    let counts = t.stream(WORDS).count("counts");
    counts.to(NUMBERS);
    counts.changes().filter(|n| n % 2 == 1).to(EVERY);
    let mut app = TestDriver::new(t);
    for _ in 0..3 {
        app.send(WORDS, "k", "x");
    }
    assert_eq!(app.received(NUMBERS), [("k".to_string(), 3)]);
    assert_eq!(
        app.received(EVERY),
        [("k".to_string(), 1), ("k".to_string(), 3)]
    );
    // Nothing changed since then.
    assert_eq!(app.received(NUMBERS), []);
}

#[test]
fn records_give_access_to_key_time_and_headers() {
    let t = Topology::new("app");
    t.stream(WORDS)
        .records()
        .filter(|r| r.headers.text("source") != Some("test"))
        .map(|mut r| {
            r.value = format!("{}/{}", r.key(), r.value);
            r.timestamp = Timestamp::from_millis(r.timestamp.as_millis() + 1);
            r.headers.insert("seen", "yes");
            r
        })
        .values()
        .to(OUT);
    let mut app = TestDriver::new(t);
    let at = Timestamp::from_millis(5);
    app.send_record(WORDS, Record::new("k", "a").at(at).header("source", "test"));
    app.send_record(WORDS, Record::new("k", "b").at(at).header("trace", "1"));
    let got = app.received_records(OUT);
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].key().as_str(), got[0].value.as_str()), ("k", "k/b"));
    assert_eq!(got[0].timestamp.as_millis(), 6);
    let headers: Vec<_> = got[0].headers.iter().collect();
    assert_eq!(headers, [("trace", &b"1"[..]), ("seen", &b"yes"[..])]);
}

#[test]
fn headers_pass_through_and_keyless_topics_stay_keyless() {
    const EVENTS: Topic<(), String> = Topic::new("events");
    const COPY: Topic<(), String> = Topic::new("copy");
    let t = Topology::new("app");
    t.stream(EVENTS).map(|e| e + "!").to(COPY);
    t.stream(EVENTS)
        .repartition_by("first", |e| e[..1].to_string())
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(EVENTS, Record::new((), "hello").header("trace", "7"));
    assert_eq!(app.received(COPY), [((), "hello!".to_string())]);
    let out = app.received_records(OUT);
    assert_eq!(
        (out[0].key().as_str(), out[0].value.as_str()),
        ("h", "hello")
    );
    assert_eq!(out[0].headers.text("trace"), Some("7"));
}

#[derive(Json, Serialize, Deserialize)]
struct Session {
    words: u64,
}

#[test]
fn process_has_state_and_any_number_of_results() {
    let t = Topology::new("app");
    t.stream(WORDS)
        .process("sessions", |session: &mut State<Session>, word, cx| {
            match word.value.as_str() {
                "end" => {
                    if let Some(s) = session.take() {
                        cx.send(format!("{} had {}", word.key(), s.words));
                        cx.send("bye".to_string());
                    }
                }
                "peek" => cx.send(format!("{}", session.is_some())),
                _ => match &mut **session {
                    Some(s) => s.words += 1,
                    new => *new = Some(Session { words: 1 }),
                },
            }
            Ok(())
        })
        .to(OUT);
    let mut app = TestDriver::new(t);
    for word in ["end", "peek", "a", "b", "peek", "end", "peek"] {
        app.send(WORDS, "k", word);
    }
    let got: Vec<_> = app.received(OUT).into_iter().map(|r| r.1).collect();
    assert_eq!(got, ["false", "true", "k had 2", "bye", "false"]);
}

const DEAD: Topic<String, String> = Topic::new("dead");
const PARSED: Topic<String, u64> = Topic::new("parsed");

fn parser(on_error: OnError) -> TestDriver {
    let t = Topology::new("app");
    t.on_error(on_error);
    t.stream(WORDS).try_map(|w| Ok(w.parse()?)).to(PARSED);
    let mut app = TestDriver::new(t);
    for word in ["1", "two", "3"] {
        app.send(WORDS, "k", word);
    }
    assert_eq!(
        app.received(PARSED),
        [("k".to_string(), 1), ("k".to_string(), 3)]
    );
    app
}

#[test]
fn bad_records_can_be_skipped_or_put_aside() {
    parser(OnError::Skip);
    let mut app = parser(OnError::dead_letters("dead"));
    let dead = app.received_records(DEAD);
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].value, "two");
    assert!(
        dead[0]
            .headers
            .text("kstreams.error")
            .unwrap()
            .contains("invalid digit")
    );
    assert_eq!(dead[0].headers.text("kstreams.topic"), Some("words"));
    assert_eq!(dead[0].headers.text("kstreams.partition"), Some("0"));
    assert_eq!(dead[0].headers.text("kstreams.offset"), Some("1"));
}

#[test]
#[should_panic(expected = "words, partition 0, offset 1: invalid digit")]
fn bad_records_stop_the_task_by_default() {
    parser(OnError::Retry);
}

#[test]
#[should_panic(expected = "use `repartition_by` first")]
fn state_needs_a_key() {
    const EVENTS: Topic<(), String> = Topic::new("events");
    let t = Topology::new("app");
    t.stream(EVENTS).count("all");
    TestDriver::new(t).send(EVENTS, (), "x");
}

/// The types of a store are enough, the functions do not have to repeat them.
#[test]
fn typed_stores_need_no_annotations() {
    const SESSIONS: Store<String, Session> = Store::new("sessions");
    const LONGEST: Store<String, String> = Store::new("longest");
    let t = Topology::new("app");
    let words = t.stream(WORDS);
    words.clone().aggregate(LONGEST, |longest, w| {
        if w.len() > longest.len() {
            *longest = w;
        }
    });
    words
        .process(SESSIONS, |session, _, cx| {
            let s = session.get_or_insert(Session { words: 0 });
            s.words += 1;
            cx.send(s.words);
            Ok(())
        })
        .to(NUMBERS);
    let mut app = TestDriver::new(t);
    app.send(WORDS, "k", "long");
    app.send(WORDS, "k", "a");
    assert_eq!(app.state(LONGEST, "k"), Some("long".to_string()));
    assert_eq!(app.received(NUMBERS).len(), 2);
}

#[test]
fn an_error_does_not_undo_other_branches() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    let words = t.stream(WORDS);
    words.clone().to(OUT);
    words.clone().try_map(|w| Ok(w.parse()?)).to(PARSED);
    words.map(|w| w.len() as u64).to(NUMBERS);
    let mut app = TestDriver::new(t);
    app.send(WORDS, "k", "no number");
    app.send(WORDS, "k", "12");
    // The first branch has seen both, the one behind the error only the second one.
    assert_eq!(app.received(OUT).len(), 2);
    assert_eq!(app.received(PARSED), [("k".to_string(), 12)]);
    assert_eq!(app.received(NUMBERS), [("k".to_string(), 2)]);
}

#[test]
fn a_new_record_keeps_the_time_of_the_old_one() {
    let t = Topology::new("app");
    t.stream(WORDS)
        .records()
        .map(|r| Record::new(r.key().clone(), r.value.len() as u64))
        .values()
        .to(NUMBERS);
    let mut app = TestDriver::new(t);
    app.send_record(WORDS, Record::new("k", "abc").at(Timestamp::from_millis(5)));
    let got = app.received_records(NUMBERS);
    assert_eq!((got[0].value, got[0].timestamp.as_millis()), (3, 5));
}

/// Time in tests does not come from the clock.
#[test]
fn every_run_of_a_test_is_the_same() {
    let run = || {
        let t = Topology::new("app");
        t.stream(WORDS).to(OUT);
        let mut app = TestDriver::new(t);
        app.send(WORDS, "a", "1");
        app.send(WORDS, "a", "2");
        app.received_records(OUT)
    };
    let first = run();
    assert!(first[0].timestamp < first[1].timestamp);
    assert_eq!(run(), first);
}
