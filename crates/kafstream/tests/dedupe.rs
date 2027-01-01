//! Dropping what came twice (A-34).

use std::collections::BTreeMap;
use std::time::Duration;

use kafstream::testing::TestDriver;
use kafstream::{Record, Timestamp, Topic, Topology};

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");

#[test]
fn the_first_one_stays() {
    for seed in 0..500 {
        let mut random = fastrand::Rng::with_seed(seed);
        let keep = random.i64(1..100);
        let t = Topology::new("app");
        // The last digit is the ID.
        let stream = t.stream(IN);
        let stream = stream.dedupe_by("seen", Duration::from_millis(keep as u64), |v| v % 10);
        stream.to(OUT);
        let mut app = TestDriver::at(t, Timestamp::from_millis(1 << 40));
        app = app.idle_after(None).round(random.usize(1..4));
        let (mut now, mut high) = (1000, 0);
        let (mut seen, mut want) = (BTreeMap::new(), Vec::new());
        for n in 0..random.u64(1..150) {
            now += random.i64(0..15);
            let (key, value) = (random.u8(..2).to_string(), n * 10 + random.u64(..4));
            // Its own time does not matter, only that of the task.
            let time = now - if random.bool() { random.i64(0..500) } else { 0 };
            let at = Timestamp::from_millis(time);
            app.send_record(IN, Record::new(key.clone(), value).at(at));
            high = high.max(time);
            let id = (key.clone(), value % 10);
            if seen.get(&id).is_none_or(|t| t + keep <= high) {
                seen.insert(id, high);
                want.push((key, value));
            }
        }
        assert_eq!(app.received(OUT), want, "seed {seed}");
    }
}

/// The time of a task stays zero until it knows something about each of its topics.
#[test]
fn ids_are_not_too_old_when_the_time_begins() {
    const OTHER: Topic<String, u64> = Topic::new("other");
    let t = Topology::new("app");
    let both = t.stream(IN).merge(t.stream(OTHER));
    let both = both.dedupe_by("seen", Duration::from_secs(60), |v| *v);
    both.to(OUT);
    let mut app = TestDriver::new(t).idle_after(None);
    app.send(IN, "a", 7u64);
    app.send(OTHER, "a", 8u64);
    app.send(IN, "a", 7u64);
    app.send(OTHER, "a", 7u64);
    assert_eq!(app.received(OUT), [("a".into(), 7), ("a".into(), 8)]);
}
