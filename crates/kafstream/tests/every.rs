//! Tables that are written less often (A-31).

use std::collections::BTreeMap;
use std::time::Duration;

use kafstream::testing::TestDriver;
use kafstream::{Record, Session, Timestamp, Topic, Topology, Tumbling, Windowed};

const A: Topic<String, i64> = Topic::new("a");
const B: Topic<String, i64> = Topic::new("b");
const OUT: Topic<String, i64> = Topic::new("out");
const JOINED: Topic<String, i64> = Topic::new("joined");
const WINDOWS: Topic<Windowed<String>, u64> = Topic::new("windows");

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

#[test]
fn the_newest_values_are_sent_at_most_that_often() {
    for seed in 0..200 {
        let mut random = fastrand::Rng::with_seed(seed);
        let every = random.i64(1..60);
        let t = Topology::new("app");
        let (a, b) = (t.table("a", A), t.table("b", B));
        a.to(OUT).every(ms(every as u64));
        let joined = a.outer_join(&b, |a, b| a.unwrap_or(&0) * 1000 + b.unwrap_or(&0));
        joined.to(JOINED).every(ms(every as u64));
        let mut app = TestDriver::at(t, Timestamp::from_millis(0)).round(random.usize(1..3));
        app = app.idle_after(Some(Duration::ZERO));
        let (mut state, mut other) = (BTreeMap::new(), BTreeMap::new());
        let (mut out, mut joined) = (BTreeMap::new(), BTreeMap::new());
        let mut now = 0;
        for value in 1..100 {
            let key = random.u8(..3).to_string();
            // The driver goes on by one with each record.
            now += 1;
            match random.u8(..4) {
                0 => {
                    app.delete(A, key.clone());
                    state.remove(&key);
                }
                1 => {
                    app.send(B, key.clone(), value);
                    other.insert(key, value);
                }
                _ => {
                    app.send(A, key.clone(), value);
                    state.insert(key, value);
                }
            }
            if random.u8(..5) > 0 {
                continue;
            }
            let take = |app: &mut TestDriver, out: &mut BTreeMap<_, _>| {
                let new = app.received_changes(OUT);
                let n = new.len();
                for (key, value) in new {
                    match value {
                        Some(value) => drop(out.insert(key, value)),
                        None => drop(out.remove(&key)),
                    }
                }
                n
            };
            // Now the time of the task is that of the driver.
            app.advance(Duration::ZERO);
            take(&mut app, &mut out);
            // Up to right before the next one, there is nothing more.
            let left = every - now % every;
            app.advance(ms(left as u64 - 1));
            now += left - 1;
            assert_eq!(take(&mut app, &mut out), 0, "seed {seed}");
            app.advance(ms(1));
            now += 1;
            take(&mut app, &mut out);
            assert_eq!(out, state, "seed {seed}");
            for (key, value) in app.received_changes(JOINED) {
                match value {
                    Some(value) => drop(joined.insert(key, value)),
                    None => drop(joined.remove(&key)),
                }
            }
            let keys = ["0", "1", "2"].map(String::from).into_iter();
            let both = keys.filter_map(|key| {
                let (a, b) = (state.get(&key), other.get(&key));
                a.or(b)?;
                Some((key, a.unwrap_or(&0) * 1000 + b.unwrap_or(&0)))
            });
            assert_eq!(joined, both.collect(), "seed {seed}");
        }
    }
}

#[test]
fn windows_send_their_last_value() {
    let t = Topology::new("app");
    let counts = t.stream(A).window(Tumbling::new(ms(10))).keep(ms(20));
    counts.count("counts").to(WINDOWS).every(ms(100));
    let mut app = TestDriver::at(t, Timestamp::from_millis(1 << 40)).idle_after(None);
    let send = |app: &mut TestDriver, time| {
        app.send_record(A, Record::new("a", 1).at(Timestamp::from_millis(time)));
        let all = app.received(WINDOWS).into_iter();
        all.map(|(w, n)| (w.start().as_millis(), n))
            .collect::<Vec<_>>()
    };
    assert_eq!(send(&mut app, 1), []);
    assert_eq!(send(&mut app, 2), []);
    assert_eq!(send(&mut app, 29), []);
    // It is deleted, so this is the last chance.
    assert_eq!(send(&mut app, 30), [(0, 2)]);
    assert_eq!(send(&mut app, 99), [(20, 1), (30, 1)]);
    // This record comes after the tick.
    assert_eq!(send(&mut app, 100), [(90, 1)]);
    assert_eq!(send(&mut app, 199), [(100, 1)]);
}

#[test]
#[should_panic = "a session gets another key"]
fn not_for_sessions() {
    let t = Topology::new("app");
    let sessions = t.stream(A).window(Session::new(ms(10))).count("counts");
    sessions.to(WINDOWS).every(ms(100));
    TestDriver::new(t);
}
