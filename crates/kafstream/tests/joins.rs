//! Joins (`docs/spec/07-joins.md`).

use std::collections::BTreeMap;
use std::time::Duration;

use kafstream::testing::TestDriver;
use kafstream::{OnError, Record, Store, Table, Timestamp, Topic, Topology, Tumbling, Windowed};

const A: Topic<String, i64> = Topic::new("a");
const B: Topic<String, i64> = Topic::new("b");
const C: Topic<String, i64> = Topic::new("c");
const TABLES: [Topic<String, i64>; 3] = [A, B, C];
const TEXT: Topic<String, String> = Topic::new("text");
const CHANGES: Topic<String, String> = Topic::new("changes");
const DEAD: Topic<String, i64> = Topic::new("dead");

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millis(ms)
}

fn text(v: Option<&impl std::fmt::Display>) -> String {
    v.map_or("-".into(), |v| v.to_string())
}

type All<'a> = [Option<&'a i64>; 3];

/// A join, and what the value of a key has to be.
type Case = (
    for<'t> fn([&Table<'t, String, i64>; 3]) -> Table<'t, String, String>,
    fn(All<'_>) -> Option<String>,
);

const CASES: [Case; 6] = [
    (
        |[a, b, _]| a.join(b, |a, b| format!("{a} {b}")),
        |[a, b, _]| Some(format!("{} {}", a?, b?)),
    ),
    (
        |[a, b, _]| a.left_join(b, |a, b| format!("{a} {}", text(b))),
        |[a, b, _]| Some(format!("{} {}", a?, text(b))),
    ),
    (
        |[a, b, _]| a.outer_join(b, |a, b| format!("{} {}", text(a), text(b))),
        |[a, b, _]| a.or(b).map(|_| format!("{} {}", text(a), text(b))),
    ),
    (
        |[a, b, c]| {
            let ab = a.join(b, |a, b| format!("{a} {b}"));
            ab.outer_join(c, |ab, c| format!("{} {}", text(ab), text(c)))
        },
        |[a, b, c]| {
            let ab = a.zip(b).map(|(a, b)| format!("{a} {b}"));
            let any = ab.is_some() || c.is_some();
            any.then(|| format!("{} {}", text(ab.as_ref()), text(c)))
        },
    ),
    (
        |[a, b, c]| {
            let bc = b.outer_join(c, |b, c| format!("{} {}", text(b), text(c)));
            a.join(&bc, |a, bc| format!("{a} {bc}"))
        },
        |[a, b, c]| {
            let bc = b.or(c).map(|_| format!("{} {}", text(b), text(c)));
            Some(format!("{} {}", a?, bc?))
        },
    ),
    // The same one on both sides.
    (
        |[a, b, _]| {
            let ab = a.left_join(b, |a, b| format!("{a} {}", text(b)));
            ab.join(b, |ab, b| format!("{ab} {b}"))
        },
        |[a, b, _]| Some(format!("{} {} {}", a?, b?, b?)),
    ),
];

#[test]
fn a_joined_table_is_the_function_of_both_sides() {
    for (n, (join, want)) in CASES.into_iter().enumerate() {
        for seed in 0..100 {
            let mut random = fastrand::Rng::with_seed(seed);
            let t = Topology::new("app");
            let tables = [t.table("a", A), t.table("b", B), t.table("c", C)];
            let joined = join([&tables[0], &tables[1], &tables[2]]);
            joined.to(TEXT);
            joined.changes().to(CHANGES);
            let mut app = TestDriver::new(t);
            let mut state = [(); 3].map(|()| BTreeMap::<String, i64>::new());
            let mut table = BTreeMap::<String, String>::new();
            for value in 0..60 {
                let (i, key) = (random.usize(..3), random.u8(..3).to_string());
                match random.u8(..3) {
                    0 => {
                        app.delete(TABLES[i], key.clone());
                        state[i].remove(&key);
                    }
                    _ => {
                        app.send(TABLES[i], key.clone(), value);
                        state[i].insert(key.clone(), value);
                    }
                }
                let get = |key: &str| want([0, 1, 2].map(|i| state[i].get(key)));
                if random.u8(..4) > 0 {
                    continue;
                }
                for (key, value) in app.received_changes(TEXT) {
                    match value {
                        Some(value) => drop(table.insert(key, value)),
                        // Nobody is told about what was not there.
                        None => assert!(table.remove(&key).is_some(), "case {n}, seed {seed}"),
                    }
                }
                let keys = ["0", "1", "2"].into_iter();
                let all = keys.filter_map(|k| Some((k.to_string(), get(k)?)));
                assert_eq!(table, all.collect(), "case {n}, seed {seed}");
                if let Some((key, last)) = app.received(CHANGES).pop() {
                    assert!(
                        get(&key).is_none_or(|now| now == last),
                        "case {n}, seed {seed}"
                    );
                }
            }
        }
    }
}

#[test]
fn records_get_the_value_that_the_table_has_at_that_moment() {
    let t = Topology::new("app");
    let prices = t.table("prices", A);
    let sales = t.stream(B);
    sales
        .clone()
        .join(&prices, |n, price| format!("{n} for {price}"))
        .to(TEXT);
    sales
        .left_join(&prices, |n, price| format!("{n} for {}", text(price)))
        .to(CHANGES);
    let mut app = TestDriver::new(t);
    app.send(B, "tea", 1);
    app.send(A, "tea", 30);
    // Its time and headers stay.
    let mut sale = Record::new("tea", 2).at(at(5));
    sale.headers.insert("shop", "7");
    app.send_record(B, sale);
    app.send(A, "tea", 40);
    app.send(A, "milk", 50);
    app.send(B, "tea", 3);
    app.delete(A, "tea");
    app.send(B, "tea", 4);
    let joined = app.received_records(TEXT);
    let all: Vec<_> = joined.iter().map(|r| r.value.as_str()).collect();
    assert_eq!(all, ["2 for 30", "3 for 40"]);
    assert_eq!(joined[0].timestamp, at(5));
    assert_eq!(joined[0].headers.text("shop"), Some("7"));
    let all: Vec<_> = app.received(CHANGES).into_iter().map(|(_, v)| v).collect();
    assert_eq!(all, ["1 for -", "2 for 30", "3 for 40", "4 for -"]);
    assert_eq!(
        app.state(Store::<String, i64>::new("prices"), "milk"),
        Some(50)
    );
    assert_eq!(app.state(Store::<String, i64>::new("prices"), "tea"), None);
}

/// Windows, tables and other keys in one topology.
#[test]
fn all_kinds_of_steps_can_be_joined() {
    const PER_TEN: Topic<Windowed<String>, String> = Topic::new("per-ten");
    let t = Topology::new("app");
    let names = t.table("names", TEXT);
    let counts = t
        .stream(A)
        .repartition_by("moved", |v| (v % 2).to_string())
        .count("counts");
    let both = counts.join(&names, |n, name| format!("{name} {n}"));
    t.stream(B)
        .window(Tumbling::new(ms(10)))
        .count("per-ten")
        .closed_after(Duration::ZERO)
        .without_window()
        .join(&both, |n, both| format!("{both} {n}"))
        .window(Tumbling::new(ms(10)))
        .reduce("again", |a, b| a + &b)
        .to(PER_TEN);
    let mut app = TestDriver::at(t, at(1)).idle_after(Some(Duration::ZERO));
    app.send(TEXT, "1", "one");
    app.send(A, "x", 5);
    app.send(A, "y", 7);
    app.advance(ms(1));
    app.send(B, "1", 0);
    app.send(B, "1", 0);
    app.advance(ms(30));
    let all = app.received(PER_TEN);
    let all: Vec<_> = all
        .iter()
        .map(|(w, v)| (w.key().as_str(), v.as_str()))
        .collect();
    assert_eq!(all, [("1", "one 2 2")]);
}

/// A record as text, with its time.
type Rec = (i64, i64);

#[test]
fn pairs_are_what_the_rules_say() {
    for seed in 0..1500 {
        let mut random = fastrand::Rng::with_seed(seed);
        let (distance, grace) = (random.i64(0..40), random.i64(0..40));
        let kind = random.u8(..3);
        let t = Topology::new("app");
        t.on_error(OnError::dead_letters("dead"));
        let all = t.stream(A);
        let evens = all.clone().filter(|v| v % 2 == 0);
        let odds = all.filter(|v| v % 2 != 0);
        let near = evens
            .near(odds, ms(distance as u64))
            .grace(ms(grace as u64));
        let pairs = match kind {
            0 => near.join("pairs", |a, b| format!("{a} {b}")),
            1 => near.left_join("pairs", |a, b| format!("{a} {}", text(b))),
            _ => near.outer_join("pairs", |a, b| format!("{} {}", text(a), text(b))),
        };
        // Nothing is late behind it.
        let sums = pairs.clone().window(Tumbling::new(ms(50)));
        let sums = sums.keep(ms(grace as u64 + 1)).count("sums");
        sums.closed_after(ms(grace as u64 + 1))
            .without_window()
            .to(Topic::new("counts"));
        pairs.to(TEXT);
        let mut app = TestDriver::at(t, at(1 << 40))
            .idle_after(None)
            .round(random.usize(1..4));

        let (mut now, jump) = (1000, random.i64(1..30));
        let mut kept = BTreeMap::<String, Vec<Rec>>::new();
        let (mut late, mut want) = (0, Vec::new());
        let mut max = 0;
        for value in 0..random.i64(1..80) {
            now += random.i64(0..jump);
            let time = now - if random.bool() { random.i64(0..90) } else { 0 };
            let key = random.u8(..2).to_string();
            app.send_record(A, Record::new(key.clone(), value).at(at(time)));
            if random.u8(..10) == 0 {
                app.advance(Duration::ZERO);
            }
            max = max.max(time);
            if time + grace < max {
                late += 1;
                continue;
            }
            let kept = kept.entry(key.clone()).or_default();
            for (other, at) in &*kept {
                if other % 2 != value % 2 && (at - time).abs() <= distance {
                    let (a, b) = if value % 2 == 0 {
                        (value, *other)
                    } else {
                        (*other, value)
                    };
                    want.push((key.clone(), format!("{a} {b}"), time.max(*at)));
                }
            }
            kept.push((value, time));
        }
        for (key, kept) in &kept {
            for (value, time) in kept {
                let partner =
                    |(other, at): &&Rec| other % 2 != value % 2 && (at - time).abs() <= distance;
                if kept.iter().any(|r| partner(&r)) {
                    continue;
                }
                match value % 2 {
                    0 if kind > 0 => want.push((key.clone(), format!("{value} -"), *time)),
                    1 if kind > 1 => want.push((key.clone(), format!("- {value}"), *time)),
                    _ => {}
                }
            }
        }
        app.send_record(A, Record::new("end", 0).at(at(now + 10_000)));
        let got = app.received_records(TEXT).into_iter();
        let mut got: Vec<_> = got
            .map(|r| (r.key().clone(), r.value.clone(), r.timestamp.as_millis()))
            .collect();
        got.sort();
        want.sort();
        assert_eq!(got, want, "seed {seed}");
        assert_eq!(app.received(DEAD).len(), late, "seed {seed}");
        let counts = app
            .received(Topic::<String, u64>::new("counts"))
            .into_iter();
        assert_eq!(
            counts.map(|c| c.1).sum::<u64>(),
            want.len() as u64,
            "seed {seed}"
        );
        // Everything is forgotten.
        app.send_record(A, Record::new("end", 0).at(at(now + 20_000)));
        app.received(TEXT);
    }
}
