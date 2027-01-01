//! Aggregations with a type of their own (A-28 to A-30 in `docs/spec`).

use kafstream::aggregate::{List, avg, count, largest, max, min, sum};
use kafstream::testing::{TestDriver, check_aggregate, check_any_order};
use kafstream::{Aggregate, OnError, Result, Topic, Topology};

const IN: Topic<String, i64> = Topic::new("in");
const OUT: Topic<String, i64> = Topic::new("out");

fn checked<A: Aggregate<i64>>(aggregate: A) {
    let mut random = fastrand::Rng::with_seed(7);
    for _ in 0..20 {
        let values: Vec<_> = (0..12).map(|_| random.i64(-5..20)).collect();
        check_aggregate(&aggregate, &values);
        check_any_order(&aggregate, &values);
    }
}

#[test]
fn the_ready_made_ones_can_be_split_and_have_no_order() {
    checked(count());
    checked(sum(|v: &i64| *v));
    checked(avg(|v: &i64| *v as f64));
    checked(min(|v: &i64| *v));
    checked(max(|v: &i64| *v));
    for n in 0..5 {
        checked(largest(n, |v: &i64| *v));
    }
}

struct Last;

impl Aggregate<i64> for Last {
    type State = i64;
    type Out = i64;

    fn add(&self, last: &mut i64, value: i64) -> Result<()> {
        *last = value;
        Ok(())
    }

    fn merge(&self, last: &mut i64, later: i64) -> Result<()> {
        *last = later;
        Ok(())
    }

    fn result(&self, last: &i64) -> i64 {
        *last
    }
}

#[test]
#[should_panic = "[3] merged with [] is not the same as [3]"]
fn a_wrong_merge_is_shown_with_the_shortest_example() {
    check_aggregate(&Last, &[3, 1, 2]);
}

#[test]
#[should_panic = "[3, 1] is not the same as [1, 3]"]
fn an_order_that_matters_is_shown() {
    check_any_order(&Last, &[3, 1, 2]);
}

#[test]
fn the_result_can_be_something_else_than_the_state() {
    const LARGEST: Topic<String, List<i64>> = Topic::new("largest");
    let t = Topology::new("app");
    let table = t
        .stream(IN)
        .aggregate_with("largest", largest(2, |v: &i64| *v));
    table.changes().map(List).to(LARGEST);
    let mut app = TestDriver::new(t);
    for v in [3, 9, 5, 1] {
        app.send(IN, "a", v);
    }
    let got: Vec<_> = app
        .received(LARGEST)
        .into_iter()
        .map(|(_, l)| l.0)
        .collect();
    assert_eq!(got, [vec![3], vec![9, 3], vec![9, 5], vec![9, 5]]);
    let store = kafstream::Store::<String, List<i64>>::new("largest");
    assert_eq!(app.state(store, "a").unwrap().0, [9, 5]);
}

#[test]
fn a_sum_that_is_too_large_is_an_error_of_the_record() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    t.stream(IN)
        .aggregate_with("sum", sum(|v: &i64| *v))
        .to(OUT);
    let mut app = TestDriver::new(t);
    for v in [i64::MAX - 1, 2, 1] {
        app.send(IN, "a", v);
    }
    assert_eq!(app.received(OUT), [("a".to_string(), i64::MAX)]);
}
