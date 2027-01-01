//! Windows (`docs/spec/06-windows.md`).

use std::collections::BTreeMap;
use std::time::Duration;

use kafstream::aggregate::{List, sum};
use kafstream::testing::TestDriver;
use kafstream::{
    Calendar, Hopping, OnError, Record, Session, Store, Timestamp, Topic, Topology, Tumbling,
    Window, Windowed,
};

type Win = Windowed<String>;

const IN: Topic<String, i64> = Topic::new("in");
const TABLE: Topic<Win, List<i64>> = Topic::new("table");
const CHANGES: Topic<Win, List<i64>> = Topic::new("changes");
const CLOSED: Topic<Win, List<i64>> = Topic::new("closed");
const COUNTS: Topic<Win, u64> = Topic::new("counts");
const DEAD: Topic<String, i64> = Topic::new("dead");

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millis(ms)
}

/// The time follows the records only, and starts at zero.
fn driver(t: Topology) -> TestDriver {
    TestDriver::at(t, at(1 << 40)).idle_after(None)
}

fn send(app: &mut TestDriver, key: &str, time: i64, value: i64) {
    app.send_record(IN, Record::new(key, value).at(at(time)));
}

fn show<V: std::fmt::Debug>(all: Vec<(Win, V)>) -> Vec<String> {
    let one = |(w, v): (Win, V)| {
        let (start, end) = (w.start().as_millis(), w.end().as_millis());
        format!("{} {start}..{end} {v:?}", w.key())
    };
    all.into_iter().map(one).collect()
}

/// The values of each window, in order. So nothing can be mixed up.
fn lists(t: &Topology, window: impl Window<Merges = ()>, keep: u64, after: u64) {
    let table = t
        .stream(IN)
        .window(window)
        .keep(ms(keep))
        .aggregate("lists", |l: &mut List<i64>, v| l.0.push(v));
    table.to(TABLE);
    table.changes().to(CHANGES);
    table.closed_after(ms(after)).to(CLOSED);
}

/// The largest one has once kept a task busy forever.
#[test]
fn a_time_that_cannot_be_right_is_an_error_of_the_record() {
    let t = Topology::new("app");
    t.on_error(OnError::dead_letters("dead"));
    lists(&t, Hopping::new(ms(1000), ms(400)), 5000, 0);
    let input = t.stream(IN);
    let sessions = input.clone().window(Session::new(ms(500)));
    sessions.count("sessions").to(COUNTS);
    input
        .clone()
        .near(input.clone(), ms(500))
        .join("pairs", |a, b| a + b)
        .to(Topic::<String, i64>::new("pairs"));
    input
        .dedupe_by("seen", ms(500), |v| *v)
        .to(Topic::<String, i64>::new("once"));
    let mut app = driver(t);
    let now = 1_800_000_000_000;
    let wrong = [i64::MAX, i64::MIN, now * 1000, now * 1_000_000];
    for (i, time) in wrong.into_iter().enumerate() {
        send(&mut app, "a", time, i as i64);
    }
    // Without a time, and the last day.
    send(&mut app, "a", -1, 8);
    send(&mut app, "a", 253_402_300_799_999, 9);
    let dead = app.received(DEAD);
    assert_eq!(dead, (0..4).map(|v| ("a".into(), v)).collect::<Vec<_>>());
    assert_eq!(app.received(COUNTS).len(), 2);
}

#[test]
fn the_start_belongs_to_a_window_and_the_end_does_not() {
    let t = Topology::new("app");
    lists(&t, Tumbling::new(ms(10)).offset(ms(3)), 1000, 5);
    let mut app = driver(t);
    for time in [2, 3, 12, 13] {
        send(&mut app, "a", time, time);
    }
    let all = ["a -7..3 [2]", "a 3..13 [3, 12]", "a 13..23 [13]"];
    let all: Vec<_> = all
        .iter()
        .map(|s| s.replace('[', "List([").replace(']', "])"))
        .collect();
    assert_eq!(show(app.received(TABLE)), all);
    assert_eq!(show(app.received(CLOSED)), all[..1]);
    send(&mut app, "b", 18, 0);
    assert_eq!(show(app.received(CLOSED)), all[1..2]);
    let state = app.state(
        Store::<Win, List<i64>>::new("lists"),
        Windowed::new("a", at(3), at(13)),
    );
    assert_eq!(state.unwrap().0, [3, 12]);
}

#[test]
fn windows_that_overlap_each_have_the_record() {
    let t = Topology::new("app");
    t.stream(IN)
        .window(Hopping::new(ms(10), ms(4)))
        .count("counts")
        .to(COUNTS);
    let mut app = driver(t);
    send(&mut app, "a", 9, 0);
    assert_eq!(
        show(app.received(COUNTS)),
        ["a 0..10 1", "a 4..14 1", "a 8..18 1"]
    );
    send(&mut app, "a", 11, 0);
    assert_eq!(show(app.received(COUNTS)), ["a 4..14 2", "a 8..18 2"]);
}

fn hours(calendar: Calendar, time: &str) -> (String, i64) {
    let t = Topology::new("app");
    t.stream(IN).window(calendar).count("counts").to(COUNTS);
    let mut app = driver(t);
    let time: jiff::Timestamp = time.parse().unwrap();
    let time = time.as_millisecond();
    // The app starts later than that.
    app.advance(ms(1 << 41));
    send(&mut app, "a", time, 0);
    let (window, _) = app.received(COUNTS).pop().unwrap();
    let (start, end) = (window.start().as_millis(), window.end().as_millis());
    assert!((start..end).contains(&time));
    let start = jiff::Timestamp::from_millisecond(start).unwrap();
    (
        start.to_string(),
        (end - window.start().as_millis()) / 3_600_000,
    )
}

#[test]
fn days_begin_at_midnight_where_the_user_lives() {
    let berlin = "Europe/Berlin";
    let day = |time| hours(Calendar::daily(berlin), time);
    assert_eq!(
        day("2026-01-10T22:59:59Z"),
        ("2026-01-09T23:00:00Z".into(), 24)
    );
    assert_eq!(
        day("2026-01-10T23:00:00Z"),
        ("2026-01-10T23:00:00Z".into(), 24)
    );
    // The clocks go forward and back.
    assert_eq!(
        day("2026-03-29T12:00:00Z"),
        ("2026-03-28T23:00:00Z".into(), 23)
    );
    assert_eq!(
        day("2026-10-25T12:00:00Z"),
        ("2026-10-24T22:00:00Z".into(), 25)
    );
    // There was no midnight on that day.
    let paulo = hours(Calendar::daily("America/Sao_Paulo"), "2018-11-04T12:00:00Z");
    assert_eq!(paulo, ("2018-11-04T03:00:00Z".into(), 23));
    let week = hours(Calendar::weekly(berlin), "2026-03-29T21:59:59Z");
    assert_eq!(week, ("2026-03-22T23:00:00Z".into(), 7 * 24 - 1));
    let month = hours(Calendar::monthly(berlin), "2024-02-29T12:00:00Z");
    assert_eq!(month, ("2024-01-31T23:00:00Z".into(), 29 * 24));
}

#[test]
fn late_records_correct_the_table_but_not_the_closed_result() {
    let t = Topology::new("app");
    t.on_error(OnError::dead_letters("dead"));
    lists(&t, Tumbling::new(ms(10)), 100, 5);
    let mut app = driver(t);
    send(&mut app, "a", 1, 1);
    send(&mut app, "b", 14, 2);
    assert_eq!(app.received(CLOSED).len(), 0);
    send(&mut app, "a", 2, 3);
    send(&mut app, "b", 15, 4);
    assert_eq!(show(app.received(CLOSED)), ["a 0..10 List([1, 3])"]);
    app.received(TABLE);
    app.received(CHANGES);
    // A correction, and one for a window that had nothing in time. Neither of them is closed again.
    send(&mut app, "a", 3, 5);
    send(&mut app, "c", 3, 6);
    let new = ["a 0..10 List([1, 3, 5])", "c 0..10 List([6])"];
    assert_eq!(show(app.received(TABLE)), new);
    assert_eq!(show(app.received(CHANGES)), new);
    // The last moment.
    send(&mut app, "b", 109, 0);
    send(&mut app, "a", 9, 7);
    assert_eq!(
        show(app.received(TABLE)).last().unwrap(),
        "a 0..10 List([1, 3, 5, 7])"
    );
    // The window is deleted, but nothing in the topic.
    send(&mut app, "b", 110, 0);
    app.received(CHANGES);
    let store = Store::<Win, List<i64>>::new("lists");
    assert!(
        app.state(store, Windowed::new("a", at(0), at(10)))
            .is_none()
    );
    send(&mut app, "a", 9, 8);
    assert_eq!(app.received(CHANGES).len(), 0);
    assert!(show(app.received(TABLE)).iter().all(|w| w.starts_with("b")));
    assert!(
        show(app.received(CLOSED))
            .iter()
            .all(|w| w.starts_with("b"))
    );
    let dead = app.received_records(DEAD).pop().unwrap();
    assert_eq!((dead.key().as_str(), dead.value), ("a", 8));
    assert_eq!(dead.headers.text("kstreams.error"), Some("late"));
}

#[test]
fn a_window_is_deleted_only_after_its_last_change_was_written() {
    let t = Topology::new("app");
    lists(&t, Tumbling::new(ms(10)), 10, 10);
    let mut app = driver(t);
    send(&mut app, "a", 1, 1);
    // Without a checkpoint in between.
    send(&mut app, "b", 1000, 2);
    assert_eq!(
        show(app.received(TABLE)),
        ["a 0..10 List([1])", "b 1000..1010 List([2])"]
    );
    assert_eq!(show(app.received(CLOSED)), ["a 0..10 List([1])"]);
}

#[derive(kafstream::Json, serde::Serialize, serde::Deserialize, Clone)]
struct Count {
    letter: String,
    n: i64,
}

/// The results of small windows are late records for large ones, if one only looks at the time of the task.
#[test]
fn windows_of_windows_have_everything_when_they_close() {
    const OUT: Topic<Win, i64> = Topic::new("out");
    for (seed, moved) in (0..60).flat_map(|seed| [(seed, false), (seed, true)]) {
        let mut random = fastrand::Rng::with_seed(seed);
        let t = Topology::new("app");
        let small = t.stream(IN);
        let tumbling = random.bool();
        let small = match tumbling {
            true => small
                .window(Tumbling::new(ms(60)))
                .aggregate_with("small", sum(|v: &i64| *v))
                .closed_after(ms(100)),
            false => small
                .window(Session::new(ms(20)))
                .aggregate_with("small", sum(|v: &i64| *v))
                .closed_after(ms(random.u64(..100))),
        };
        // The result has to know its window also if this takes some time.
        let small = small.map_async(3, (), async |(), v| {
            tokio::task::yield_now().await;
            Ok(v)
        });
        let small = match moved {
            true => small
                .records()
                .map(|r| Count {
                    letter: r.key().key().clone(),
                    n: r.value,
                })
                .without_window()
                .repartition_by("letters", |v| v.letter.clone())
                .map(|v| v.n),
            false => small.without_window(),
        };
        // And one more.
        let large = small
            .window(Tumbling::new(ms(600)))
            .aggregate_with("large", sum(|v: &i64| *v))
            .closed_after(ms(random.u64(..2)))
            .without_window()
            .window(Tumbling::new(ms(1200)))
            .aggregate_with("largest", sum(|v: &i64| *v));
        large.closed_after(ms(random.u64(..2))).to(OUT);
        let mut app = driver(t).round(random.usize(1..4));
        let (mut time, mut want) = (0, BTreeMap::new());
        for _ in 0..200 {
            time += random.i64(0..40) * random.i64(0..2);
            let key = ["a", "b", "c", "d", "e"][random.usize(..5)];
            send(&mut app, key, time, 1);
            *want.entry((time / 1200, key.to_string())).or_insert(0) += 1;
            if random.u8(..20) == 0 {
                app.advance(Duration::ZERO);
            }
        }
        // Sessions may go beyond the end of a window. Those of the last records do not matter.
        let far = (time / 1200 + 10) * 1200;
        for i in 0..5 {
            send(&mut app, "end", far + i * 1200, 0);
            app.advance(Duration::ZERO);
        }
        let mut got = BTreeMap::new();
        let mut order = Vec::new();
        for r in app.received_records(OUT) {
            let window = r.key().clone();
            assert_eq!(r.timestamp, at(window.end().as_millis() - 1));
            order.push((window.end().as_millis(), window.key().clone()));
            if window.key() != "end" {
                let id = (window.start().as_millis() / 1200, window.into_key());
                assert!(got.insert(id, r.value).is_none(), "closed twice");
            }
        }
        assert!(order.is_sorted(), "{order:?}");
        match tumbling {
            true => assert_eq!(got, want, "seed {seed}, moved: {moved}"),
            // They have the time of their end, which may be in the next window.
            false => assert_eq!(
                got.values().sum::<i64>(),
                200,
                "seed {seed}, moved: {moved}"
            ),
        }
    }
}

/// One of the windows with its records, as the rules in the spec describe it.
#[derive(Clone, Default)]
struct Model {
    /// Time and value of each record.
    records: Vec<(i64, i64)>,
    sent: bool,
}

#[derive(Default, Debug, PartialEq)]
struct Seen {
    /// The newest value in the topic of the table. Sessions that became others are not there.
    table: BTreeMap<(i64, i64, String), Vec<i64>>,
    closed: Vec<((i64, i64, String), Vec<i64>)>,
    late: Vec<i64>,
}

fn sorted(mut values: Vec<i64>) -> Vec<i64> {
    values.sort();
    values
}

fn seen(app: &mut TestDriver) -> Seen {
    let id = |w: Win| (w.start().as_millis(), w.end().as_millis(), w.into_key());
    let mut all = Seen::default();
    for (w, v) in app.received(TABLE) {
        // Without a value it is deleted.
        match v.0.is_empty() {
            true => all.table.remove(&id(w)),
            false => all.table.insert(id(w), sorted(v.0)),
        };
    }
    let closed = app.received(CLOSED).into_iter();
    all.closed = closed.map(|(w, v)| (id(w), sorted(v.0))).collect();
    all.late = app.received(DEAD).into_iter().map(|(_, v)| v).collect();
    all
}

/// Random records, many of them late, and the number of windows that are closed at once.
fn records(random: &mut fastrand::Rng) -> Vec<(String, i64, i64)> {
    let (mut now, jump) = (1000, random.i64(1..80));
    let mut all: Vec<_> = (0..random.i64(1..120))
        .map(|n| {
            now += random.i64(0..jump);
            let late = match random.u8(0..4) {
                0 => random.i64(0..400),
                1 => random.i64(0..60),
                _ => 0,
            };
            (random.i64(0..3).to_string(), now - late, n)
        })
        .collect();
    if random.bool() {
        // Everything is over.
        all.push(("end".to_string(), now + 1000, -1));
    }
    all
}

fn check(
    app: Topology,
    random: &mut fastrand::Rng,
    input: &[(String, i64, i64)],
    want: Seen,
    what: &str,
) {
    app.on_error(OnError::dead_letters("dead"));
    let mut app = driver(app).round(random.usize(1..5));
    for (key, time, value) in input {
        send(&mut app, key, *time, *value);
        if random.u8(0..10) == 0 {
            app.advance(Duration::ZERO);
        }
    }
    let mut got = seen(&mut app);
    got.closed.sort();
    let mut want = want;
    want.closed.sort();
    assert_eq!(got, want, "{what}");
}

#[test]
fn windows_do_what_the_rules_say() {
    for seed in 0..2000 {
        let mut random = fastrand::Rng::with_seed(seed);
        let every = random.i64(1..40);
        let size = every * random.i64(1..4) + random.i64(0..every);
        let keep = random.i64(1..200);
        let after = random.i64(0..=keep);
        let input = records(&mut random);
        let t = Topology::new("app");
        let window = Hopping::new(ms(size as u64), ms(every as u64));
        lists(&t, window, keep as u64, after as u64);

        let mut windows = BTreeMap::<(i64, i64, String), Model>::new();
        let mut want = Seen::default();
        let mut now = 0;
        let close = |windows: &mut BTreeMap<_, Model>, want: &mut Seen, now: i64| {
            for (id, w) in windows.iter_mut() {
                let id: &(i64, i64, String) = id;
                if !w.sent && id.1 + after <= now {
                    w.sent = true;
                    let values = w.records.iter().map(|r| r.1).collect();
                    want.closed.push((id.clone(), sorted(values)));
                }
            }
        };
        for (key, time, value) in &input {
            now = now.max(*time);
            close(&mut windows, &mut want, now);
            let mut start = time.div_euclid(every) * every;
            let mut late = true;
            while start + size > *time {
                let end = start + size;
                if end + keep > now {
                    late = false;
                    let w = windows.entry((start, end, key.clone())).or_default();
                    // It has no result if this is the first record.
                    w.sent |= end + after <= now;
                    w.records.push((*time, *value));
                }
                start -= every;
            }
            if late {
                want.late.push(*value);
            }
        }
        for (id, w) in windows {
            want.table
                .insert(id, w.records.iter().map(|r| r.1).collect());
        }
        check(t, &mut random, &input, want, &format!("seed {seed}"));
    }
}

#[test]
fn sessions_do_what_the_rules_say() {
    for seed in 0..3000 {
        let mut random = fastrand::Rng::with_seed(seed);
        let gap = random.i64(1..60);
        let keep = random.i64(1..300);
        let after = random.i64(0..=keep);
        let with_closed = random.bool();
        let mut input = records(&mut random);
        // They are closed up to a second later than possible.
        input.push(("end".to_string(), input.last().unwrap().1 + 2000, -1));
        let t = Topology::new("app");
        let table = t
            .stream(IN)
            .window(Session::new(ms(gap as u64)))
            .keep(ms(keep as u64))
            .aggregate(
                "lists",
                |l: &mut List<i64>, v| l.0.push(v),
                |l, later| l.0.extend(later.0),
            );
        table.to(TABLE);
        if with_closed {
            table.closed_after(ms(after as u64)).to(CLOSED);
        }

        let start = |w: &Model| w.records.iter().map(|r| r.0).min().unwrap();
        let end = |w: &Model| w.records.iter().map(|r| r.0).max().unwrap() + gap;
        let id = |key: &str, w: &Model| (start(w), end(w), key.to_string());
        let values = |w: &Model| sorted(w.records.iter().map(|r| r.1).collect());
        let mut keys = BTreeMap::<String, Vec<Model>>::new();
        let mut want = Seen::default();
        let mut now = 0;
        for (key, time, value) in &input {
            now = now.max(*time);
            for (key, sessions) in &mut keys {
                for w in sessions.iter_mut() {
                    if with_closed && !w.sent && end(w) + after <= now {
                        w.sent = true;
                        want.closed.push((id(key, w), values(w)));
                    }
                }
                for old in sessions.extract_if(.., |w| end(w) + keep <= now) {
                    // It stays in the topic.
                    want.table.insert(id(key, &old), values(&old));
                }
            }
            let sessions = keys.entry(key.clone()).or_default();
            let due = with_closed && time + gap + after <= now;
            let near = |w: &Model| w.records.iter().any(|r| (r.0 - time).abs() < gap);
            let inside = |w: &Model| start(w) <= *time && *time <= end(w) - gap;
            let is_mine: Box<dyn Fn(&Model) -> bool> =
                if due && sessions.iter().any(|w| w.sent && inside(w)) {
                    Box::new(|w| w.sent && inside(w))
                } else if sessions.iter().any(|w| !w.sent && near(w)) || !due {
                    Box::new(|w| !w.sent && near(w))
                } else {
                    Box::new(near)
                };
            let mine: Vec<_> = sessions.extract_if(.., |w| is_mine(w)).collect();
            if mine.is_empty() && time + gap + keep <= now {
                want.late.push(*value);
                continue;
            }
            let sent = mine.first().map_or(due, |w| w.sent);
            let mut records: Vec<_> = mine.into_iter().flat_map(|w| w.records).collect();
            records.push((*time, *value));
            sessions.push(Model { records, sent });
        }
        for (key, sessions) in keys {
            for w in sessions {
                want.table.insert(id(&key, &w), values(&w));
            }
        }
        check(t, &mut random, &input, want, &format!("seed {seed}"));
    }
}

#[test]
fn wrong_windows_are_rejected_at_startup() {
    let error = |build: &dyn Fn(&Topology)| {
        let t = Topology::new("app");
        build(&t);
        let start = std::panic::AssertUnwindSafe(|| TestDriver::new(t));
        let panic = std::panic::catch_unwind(start).err().expect("refused");
        panic.downcast::<String>().unwrap()
    };
    let bad = |window: Hopping| error(&move |t| drop(t.stream(IN).window(window).count("n")));
    assert!(bad(Hopping::new(ms(0), ms(1))).contains("windows.rs:"));
    assert!(bad(Hopping::new(Duration::from_nanos(1), ms(1))).contains("whole milliseconds"));
    assert!(bad(Hopping::new(ms(10), ms(11))).contains("time between the windows"));
    let zone = error(&|t| drop(t.stream(IN).window(Calendar::daily("Mars")).count("n")));
    assert!(zone.contains("Mars"), "{zone}");
    let twice = error(&|t| {
        let counts = t.stream(IN).window(Tumbling::new(ms(10))).count("n");
        counts.closed().ignore();
        counts.closed_after(ms(5)).ignore();
    });
    assert!(twice.contains("two different times"), "{twice}");
    let long = error(&|t| {
        let windows = t.stream(IN).window(Tumbling::new(ms(10))).keep(ms(20));
        windows.count("n").closed_after(ms(21)).ignore();
    });
    assert!(long.contains("deleted before"), "{long}");
    let nowhere = error(&|t| {
        let windows = t.stream(IN).window(Tumbling::new(ms(10)));
        drop(windows.count("n").closed());
    });
    assert!(nowhere.contains("goes nowhere"), "{nowhere}");
}

/// The late record is fine. If it were skipped, the result would be lost with it.
#[test]
#[should_panic = "was closed"]
fn an_error_behind_closed_is_not_that_of_a_late_record() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    let windows = t.stream(IN).window(Tumbling::new(ms(10)));
    let closed = windows.count("counts").closed_after(Duration::ZERO);
    let closed = closed.records().try_map(|r| {
        anyhow::ensure!(r.key().key() != "c", "broken");
        Ok(r)
    });
    closed.values().to(COUNTS);
    // Only one window at a time, so that the late record comes before the tick.
    let mut app = driver(t).round(1);
    for key in ["a", "b", "c"] {
        send(&mut app, key, 1, 0);
    }
    send(&mut app, "a", 10, 0);
    send(&mut app, "c", 2, 0);
}
