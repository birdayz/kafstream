//! `map_async` (A-52), as users see it.

use std::time::Duration;

use anyhow::ensure;
use kafstream::testing::TestDriver;
use kafstream::{OnError, Result, Store, Topic, Topology};

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const DEAD: Topic<String, u64> = Topic::new("dead");
const SUMS: Store<String, u64> = Store::new("sums");

/// Later records get their answer earlier.
async fn double(n: u64) -> Result<u64> {
    tokio::time::sleep(Duration::from_millis(20 / n.max(1))).await;
    ensure!(n != 13, "unlucky");
    Ok(2 * n)
}

#[test]
fn results_go_on_with_their_key_and_state() {
    let t = Topology::new("app");
    t.stream(IN)
        .map_async(2, (), async |(), n| double(n).await)
        .filter(|n| *n != 4)
        // One after the other.
        .map_async(8, 1, async |one, n| Ok(n + one))
        .reduce(SUMS, |a, b| a * 10 + b)
        .changes()
        .to(OUT);
    let mut app = TestDriver::new(t);
    for (key, n) in [("a", 1u64), ("b", 2), ("b", 3), ("a", 4)] {
        app.send(IN, key, n);
    }
    let expected = [("a", 3), ("b", 7), ("a", 39)];
    assert_eq!(app.received(OUT), expected.map(|(k, n)| (k.to_string(), n)));
    assert_eq!(app.state(SUMS, "a"), Some(39));
}

#[test]
fn a_call_that_fails_is_an_error_of_its_record() {
    let t = Topology::new("app");
    t.on_error(OnError::dead_letters("dead"));
    t.stream(IN)
        .map_async(2, (), async |(), n| double(n).await)
        .try_map(|n| {
            ensure!(n != 6, "after the call");
            Ok(n)
        })
        .to(OUT);
    let mut app = TestDriver::new(t);
    for n in [1u64, 13, 3, 5] {
        app.send(IN, "a", n);
    }
    let values = |r: Vec<(String, u64)>| r.into_iter().map(|r| r.1).collect::<Vec<_>>();
    assert_eq!(values(app.received(OUT)), [2, 10]);
    // As they came.
    assert_eq!(values(app.received(DEAD)), [13, 3]);
}

#[tokio::test]
async fn the_test_can_be_async_itself() {
    let t = Topology::new("app");
    let map = t.stream(IN);
    map.map_async(1, (), async |(), n| double(n).await).to(OUT);
    let mut app = TestDriver::new(t);
    app.send(IN, "a", 7u64);
    assert_eq!(app.received(OUT), [("a".to_string(), 14)]);
}

#[test]
fn at_least_one_call_has_to_be_possible() {
    let t = Topology::new("app");
    let stream = t.stream(IN);
    stream
        .map_async(0, (), async |(), n| double(n).await)
        .to(OUT);
    let error = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| TestDriver::new(t)));
    let error = error.err().unwrap();
    let text = error.downcast_ref::<String>().unwrap();
    assert!(
        text.contains("map_async at") && text.contains("calls.rs"),
        "{text}"
    );
}
