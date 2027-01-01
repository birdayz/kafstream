//! Tables that are grouped by another key (W-14 in `docs/spec`).

use std::collections::BTreeMap;

use kafstream::aggregate::{Group, avg, count, sum};
use kafstream::testing::{TestDriver, check_any_order, check_reversible};
use kafstream::{Aggregate, Json, OnError, Result, Reversible, Store, Topic, Topology};
use serde::{Deserialize, Serialize};

#[derive(Json, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Home {
    city: String,
    rooms: u64,
}

const HOMES: Topic<u64, Home> = Topic::new("homes");
const OWNERS: Topic<u64, String> = Topic::new("owners");
const NUMBERS: Topic<u64, u64> = Topic::new("numbers");
const PER_CITY: Topic<String, u64> = Topic::new("per-city");
const ROOMS: Topic<String, u64> = Topic::new("rooms");

fn home(city: &str, rooms: u64) -> Home {
    let city = city.into();
    Home { city, rooms }
}

fn map<const N: usize>(all: [(&str, u64); N]) -> BTreeMap<String, u64> {
    all.map(|(k, v)| (k.to_string(), v)).into()
}

#[test]
fn a_key_that_moves_is_only_in_its_new_group() {
    let t = Topology::new("app");
    let homes = t.table("homes", HOMES);
    let count = homes
        .group_by("count", |_, h| h.city.clone())
        .count("per-city");
    count.to(PER_CITY);
    homes
        .group_by("rooms", |_, h| h.city.clone())
        .aggregate_with("rooms", sum(|h: &Home| h.rooms))
        .to(ROOMS);
    let mut app = TestDriver::new(t);
    app.send(HOMES, 1u64, home("Rome", 3));
    app.send(HOMES, 2u64, home("Rome", 4));
    app.send(HOMES, 3u64, home("Oslo", 5));
    assert_eq!(app.table(PER_CITY), map([("Rome", 2), ("Oslo", 1)]));
    assert_eq!(app.table(ROOMS), map([("Rome", 7), ("Oslo", 5)]));

    app.send(HOMES, 1u64, home("Oslo", 2));
    app.send(HOMES, 2u64, home("Rome", 1));
    assert_eq!(app.table(PER_CITY), map([("Rome", 1), ("Oslo", 2)]));
    assert_eq!(app.table(ROOMS), map([("Rome", 1), ("Oslo", 7)]));
    let store = Store::<String, Group<u64>>::new("rooms");
    let oslo = app.state(store, "Oslo").unwrap();
    assert_eq!((oslo.members, oslo.state), (2, 7));

    // The last one has left.
    app.delete(HOMES, 2u64);
    assert_eq!(app.table(PER_CITY), map([("Oslo", 2)]));
    assert_eq!(app.table(ROOMS), map([("Oslo", 7)]));
    assert!(app.state(store, "Rome").is_none());
}

#[test]
fn nothing_is_sent_if_nothing_has_changed() {
    let t = Topology::new("app");
    let count = t.table("homes", HOMES);
    let count = count.group_by("by-city", |_, h| h.city.clone());
    count.count("per-city").changes().to(PER_CITY);
    let mut app = TestDriver::new(t);
    app.send(HOMES, 1u64, home("Rome", 3));
    app.send(HOMES, 1u64, home("Rome", 3));
    assert_eq!(app.received(PER_CITY), [("Rome".to_string(), 1)]);
    // One change of the group, and not one down and one up.
    app.send(HOMES, 1u64, home("Rome", 4));
    assert_eq!(app.received(PER_CITY), [("Rome".to_string(), 1)]);
}

#[test]
fn joined_tables_and_groups_can_be_grouped() {
    let t = Topology::new("app");
    let (homes, owners) = (t.table("homes", HOMES), t.table("owners", OWNERS));
    let joined = homes.join(&owners, |home, owner| format!("{owner}/{}", home.city));
    let per = joined
        .group_by("by-both", |_, both| both.clone())
        .count("per");
    // How many owners have how many homes in a city.
    per.group_by("by-count", |_, n| *n)
        .partitions(1)
        .count("counts")
        .to(Topic::<u64, u64>::new("counts"));
    let mut app = TestDriver::new(t);
    for id in 1..=3u64 {
        app.send(HOMES, id, home("Rome", 1));
        app.send(OWNERS, id, "ann");
    }
    let counts = Topic::<u64, u64>::new("counts");
    assert_eq!(app.table(counts), [(3, 1)].into());
    app.send(OWNERS, 3u64, "bob");
    assert_eq!(app.table(counts), [(2, 1), (1, 1)].into());
    app.delete(HOMES, 1u64);
    assert_eq!(app.table(counts), [(1, 2)].into());
}

#[test]
fn the_ready_made_ones_can_take_back() {
    let mut random = fastrand::Rng::with_seed(7);
    for _ in 0..20 {
        let values: Vec<_> = (0..10).map(|_| random.i64(-5..20)).collect();
        check_reversible(&count(), &values);
        check_reversible(&sum(|v: &i64| *v), &values);
        check_reversible(&avg(|v: &i64| *v as f64), &values);
    }
}

struct Broken;

impl Aggregate<i64> for Broken {
    type State = i64;
    type Out = i64;

    fn add(&self, n: &mut i64, value: i64) -> Result<()> {
        *n = (*n).max(value);
        Ok(())
    }

    fn merge(&self, n: &mut i64, later: i64) -> Result<()> {
        self.add(n, later)
    }

    fn result(&self, n: &i64) -> i64 {
        *n
    }
}

impl Reversible<i64> for Broken {
    fn remove(&self, n: &mut i64, value: i64) -> Result<()> {
        if *n == value {
            *n = 0;
        }
        Ok(())
    }
}

#[test]
#[should_panic = "[3, 5] without 5 is not the same as [3]"]
fn one_that_cannot_is_shown() {
    check_any_order(&Broken, &[3, 5]);
    check_reversible(&Broken, &[3, 5]);
}

/// If it was skipped, the group would be wrong for good (`Groups.lean::skipping_is_wrong`).
#[test]
#[should_panic = "the sum is too large"]
fn an_error_in_a_group_is_never_skipped() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    t.table("homes", HOMES)
        .group_by("by-city", |_, h| h.city.clone())
        .aggregate_with("rooms", sum(|h: &Home| h.rooms))
        .to(ROOMS);
    let mut app = TestDriver::new(t);
    app.send(HOMES, 1u64, home("Rome", u64::MAX));
    app.send(HOMES, 2u64, home("Rome", 1));
}

/// A step that fails is skipped, but the table has changed.
#[test]
fn other_tables_hear_of_a_change_even_if_a_step_fails() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    let (homes, owners) = (t.table("homes", HOMES), t.table("owners", OWNERS));
    homes
        .changes()
        .try_map(|h| match h.rooms {
            0 => anyhow::bail!("no rooms"),
            n => Ok(n),
        })
        .for_each(|_| ());
    let joined = homes.join(&owners, |h, owner| format!("{owner}: {}", h.rooms));
    joined
        .changes()
        .try_map(|text| match text.ends_with(" 0") {
            true => anyhow::bail!("no rooms"),
            false => Ok(text),
        })
        .for_each(|_| ());
    let texts = Topic::<u64, String>::new("texts");
    joined.to(texts);
    homes
        .group_by("by-city", |_, h| h.city.clone())
        .aggregate_with("rooms", sum(|h: &Home| h.rooms))
        .to(ROOMS);
    // The same for an aggregation.
    let newest = t.stream(NUMBERS).reduce("newest", |_, new| new);
    newest
        .changes()
        .try_map(|n| 10u64.checked_div(n).ok_or(anyhow::anyhow!("zero")))
        .for_each(|_| ());
    let named = Topic::<u64, String>::new("named");
    newest
        .join(&owners, |n, owner| format!("{owner}: {n}"))
        .to(named);
    let mut app = TestDriver::new(t);
    app.send(OWNERS, 1u64, "ann");
    app.send(HOMES, 1u64, home("Rome", 3));
    app.send(HOMES, 1u64, home("Rome", 0));
    app.send(NUMBERS, 1u64, 3u64);
    app.send(NUMBERS, 1u64, 0u64);
    assert_eq!(app.table(named), [(1, "ann: 0".to_string())].into());
    assert_eq!(app.table(texts), [(1, "ann: 0".to_string())].into());
    assert_eq!(app.table(ROOMS), map([("Rome", 0)]));
}
