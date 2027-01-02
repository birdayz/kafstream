//! Waiting on a stream–table join miss (J-14 to J-16).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kafstream::testing::TestDriver;
use kafstream::{OnError, Record, Timestamp, Topic, Topology};

const ITEMS: Topic<String, i64> = Topic::new("items");
const PRICES: Topic<String, i64> = Topic::new("prices");
const OUT: Topic<String, i64> = Topic::new("out");

#[test]
fn waiting_is_local_to_one_join() {
    const NOW: Topic<String, i64> = Topic::new("now");
    const LEFT: Topic<String, i64> = Topic::new("left");
    let t = Topology::new("app");
    let prices = t.table("prices", PRICES);
    let items = t.stream(ITEMS);
    let total = |n, price: &i64| n * price;
    items
        .clone()
        .join(prices.wait_on_miss("pending"), total)
        .to(OUT);
    items.clone().join(&prices, total).to(NOW);
    items
        .left_join(&prices, |n, price| n * price.copied().unwrap_or_default())
        .to(LEFT);

    let mut app = TestDriver::new(t);
    app.send(ITEMS, "a", 2);
    assert!(app.received(OUT).is_empty());
    assert!(app.received(NOW).is_empty());
    assert_eq!(app.received(LEFT), [("a".into(), 0)]);
    app.send(PRICES, "a", 7);
    app.send(PRICES, "a", 8);
    assert_eq!(app.received(OUT), [("a".into(), 14)]);
    assert!(app.received(NOW).is_empty());
    assert!(app.received(LEFT).is_empty());
    app.send(ITEMS, "a", 3);
    for topic in [NOW, LEFT, OUT] {
        assert_eq!(app.received(topic), [("a".into(), 24)]);
    }
}

#[test]
#[should_panic(expected = "use a constant key such as `0u64` instead of `()`")]
fn waiting_rejects_a_unit_key_after_repartition() {
    let t = Topology::new("app");
    let events = t.stream(ITEMS).repartition("all", |_| ());
    let prices = events.clone().filter(|n| *n > 0).reduce("prices", |_, b| b);
    events
        .filter(|n| *n < 0)
        .join(prices.wait_on_miss("pending"), |n, p| n * p)
        .ignore();
    TestDriver::new(t);
}

#[test]
fn ordinary_joins_need_no_storable_values() {
    struct Transient(i64);
    let t = Topology::new("app");
    let prices = t.table("prices", PRICES);
    let taxes = t.table("taxes", Topic::<String, i64>::new("taxes"));
    let total = prices.join(&taxes, |a, b| Transient(a + b));
    t.stream(ITEMS)
        .map(Transient)
        .join(&total, |n, price| n.0 * price.0)
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send(PRICES, "a", 5);
    app.send(Topic::<String, i64>::new("taxes"), "a", 1);
    app.send(ITEMS, "a", 2);
    assert_eq!(app.received(OUT), [("a".into(), 12)]);
}

#[test]
fn ordinary_joins_accept_explicit_reborrows() {
    let t = Topology::new("app");
    let mut prices = Box::new(t.table("prices", PRICES));
    let items = t.stream(ITEMS);
    let total = |n, price: &i64| n * price;
    let shared = prices.as_ref();
    items.clone().join(shared, total).to(OUT);
    items.clone().join(&*prices, total).to(OUT);
    let mutable = prices.as_mut();
    items.join(&*mutable, total).to(OUT);
    let mut app = TestDriver::new(t);
    app.send(PRICES, "a", 5);
    app.send(ITEMS, "a", 2);
    assert_eq!(app.received(OUT), vec![("a".into(), 10); 3]);
}

#[test]
fn a_match_survives_replacement_deletion_and_new_hits() {
    let t = Topology::new("app");
    let prices = t.table("prices", PRICES);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sent = seen.clone();
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |v, p| v + 100 * p)
        .inspect(move |v| sent.lock().unwrap().push(*v))
        .to(OUT);
    let mut app = TestDriver::new(t).round(1);
    for i in 0..10 {
        app.send(ITEMS, "a", i);
    }
    app.advance(Duration::from_secs(60 * 60 * 24 * 30));
    assert!(app.received(OUT).is_empty());
    app.send(PRICES, "a", 1);
    assert_eq!(*seen.lock().unwrap(), [100]);
    app.send(PRICES, "a", 2);
    app.send(ITEMS, "a", 10);
    app.delete(PRICES, "a");
    app.send(ITEMS, "a", 11);
    app.send(PRICES, "a", 3);
    app.send(PRICES, "a", 4);
    app.delete(PRICES, "a");
    assert_eq!(seen.lock().unwrap().len(), 8);
    let mut expected = (100..110).collect::<Vec<_>>();
    expected.extend([210, 311]);
    assert_eq!(
        app.received(OUT),
        expected
            .into_iter()
            .map(|v| ("a".into(), v))
            .collect::<Vec<_>>()
    );
    app.send(PRICES, "a", 5);
    app.send(ITEMS, "a", 12);
    assert_eq!(app.received(OUT), [("a".into(), 512)]);
}

#[test]
fn identical_occurrences_keep_their_time_key_and_nullable_headers() {
    let t = Topology::new("app");
    let a = t.table("a", PRICES);
    let b = t.table("b", Topic::new("tax"));
    let total = a.join(&b, |p, tax: &i64| p + tax);
    t.stream(ITEMS)
        .join(total.wait_on_miss("pending"), |v, p| v * p)
        .to(OUT);
    let mut app = TestDriver::new(t).round(1);
    for k in ["", "a\0b"] {
        let mut r = Record::new(k, 2)
            .at(Timestamp::from_millis(12))
            .header("id", [255]);
        r.headers.append_nullable("id", None);
        r.headers.append("id", []);
        app.send_record(ITEMS, r.clone());
        app.send_record(ITEMS, r.clone());
        app.send(PRICES, k, 10);
        assert!(app.received(OUT).is_empty());
        app.send(Topic::<String, i64>::new("tax"), k, 2);
        app.send(PRICES, k, 20);
        app.send_record(ITEMS, r.clone());
        let mut held = r.clone();
        held.value = 24;
        r.value = 44;
        assert_eq!(app.received_records(OUT), [held.clone(), held, r]);
    }
}

#[test]
fn an_invalid_header_name_cannot_enter_the_queue() {
    // Kafka v2 batch with one record, one null header and a non-UTF-8 name (ff).
    // The client can forward it as bytes, but iteration stops at that name.
    let mut batch = [0u8; 71];
    batch[11] = 59;
    batch[16] = 2;
    batch[17..21].copy_from_slice(&0x607effbdu32.to_be_bytes());
    batch[60] = 1;
    batch[61..].copy_from_slice(&[18, 0, 0, 0, 1, 1, 2, 2, 255, 1]);
    let batch = kafka_client::records::batches(batch.to_vec().into()).unwrap();
    let mut buf = Vec::new();
    let raw = batch[0].records(&mut buf).unwrap().next().unwrap().unwrap();
    let mut bad = Record::new("a", 1);
    bad.headers = raw.headers.into();
    assert_eq!(bad.headers.len(), 1);

    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    let prices = t.table("prices", PRICES);
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |n, _| n)
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(ITEMS, bad);
    app.send(ITEMS, "a", 2);
    app.send(PRICES, "a", 3);
    assert_eq!(app.received(OUT), [("a".into(), 2)]);
}

#[test]
fn a_release_can_make_another_table_ready() {
    let t = Topology::new("app");
    let rates = t.table("rates", PRICES);
    let prices = t
        .stream(Topic::<String, i64>::new("quotes"))
        .join(rates.wait_on_miss("quotes"), |v, rate| v * rate)
        .reduce("prices", |a, b| a + b);
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |v, price| v * price)
        .reduce("totals", |a, b| a + b)
        .to(OUT);
    let mut app = TestDriver::new(t).round(1);
    for key in ["a", "b"] {
        app.send(ITEMS, key, 2);
        app.send(ITEMS, key, 3);
        app.send(Topic::<String, i64>::new("quotes"), key, 5);
        app.send(Topic::<String, i64>::new("quotes"), key, 1);
    }
    app.send(PRICES, "a", 2);
    app.send(PRICES, "b", 3);
    assert_eq!(app.table(OUT), [("a".into(), 50), ("b".into(), 75)].into());
}

#[test]
fn a_missing_match_does_not_hold_windows_open() {
    use kafstream::{Tumbling, Windowed};
    const CLOSED: Topic<Windowed<String>, u64> = Topic::new("closed");
    const DEAD: Topic<String, i64> = Topic::new("dead");
    let t = Topology::new("app");
    t.on_error(OnError::dead_letters("dead"));
    let prices = t.table("prices", PRICES);
    let size = Duration::from_secs(10);
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |v, p| v * p)
        .window(Tumbling::new(size))
        .keep(size)
        .count("counts")
        .closed_after(Duration::ZERO)
        .to(CLOSED);
    let mut app = TestDriver::new(t);
    app.send(ITEMS, "a", 1);
    app.send(PRICES, "b", 2);
    app.send(ITEMS, "b", 3);
    app.advance(Duration::from_secs(120));
    let got = app.received(CLOSED);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0.key(), "b");
    app.send(PRICES, "a", 4);
    app.advance(Duration::from_secs(120));
    assert!(app.received(CLOSED).is_empty());
    assert!(app.received(DEAD).is_empty());

    // A late hit still has its raw input, unlike a late release on a tick.
    let late = Record::new("a".to_string(), 5).at(Timestamp::from_millis(1));
    app.send_record(ITEMS, late);
    let dead = app.received_records(DEAD);
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].value, 5);
    assert_eq!(dead[0].headers.text("kstreams.error"), Some("late"));
}

#[test]
fn release_is_fair_even_when_one_key_stays_busy() {
    let t = Topology::new("app");
    let prices = t.table("prices", PRICES);
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |v, _| v)
        .to(OUT);
    let mut app = TestDriver::new(t).round(1);
    for i in 0..20 {
        app.send(ITEMS, "a", i);
    }
    app.send(ITEMS, "z", 42);
    app.send(PRICES, "a", 1);
    app.send(PRICES, "z", 1);
    for i in 20..40 {
        app.send(ITEMS, "a", i);
    }
    let got = app.received(OUT);
    assert!(got[..3].contains(&("z".into(), 42)));
    assert_eq!(got.len(), 41);
}

#[test]
fn a_skipped_update_leaves_earlier_records_waiting() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    let prices = t.table("prices", PRICES);
    prices
        .changes()
        .try_map(|v| {
            anyhow::ensure!(v != 7, "skip this update");
            Ok(v)
        })
        .to(Topic::new("checked"));
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |n, price| 100 * n + price)
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send(ITEMS, "a", 1);
    app.send(PRICES, "a", 7);
    app.send(ITEMS, "a", 2);
    assert!(app.received(OUT).is_empty());
    app.send(PRICES, "a", 8);
    assert_eq!(app.received(OUT), [("a".into(), 108), ("a".into(), 207)]);
}

#[test]
fn any_interleaving_agrees_with_the_first_available_value() {
    for seed in 0..50 {
        let mut rng = fastrand::Rng::with_seed(seed);
        let t = Topology::new("app");
        t.on_error(OnError::Skip);
        let prices = t.table("prices", PRICES);
        // A skipped update permits hits between unresolved misses (A-21).
        prices
            .changes()
            .try_map(|v| {
                anyhow::ensure!(v % 3 != 0, "skip this update");
                Ok(v)
            })
            .to(Topic::new("checked"));
        t.stream(ITEMS)
            .join(prices.wait_on_miss("pending"), |v, p| v + 1000 * p)
            .to(OUT);
        let mut app = TestDriver::new(t).round(1 + seed as usize % 4);
        let mut records = BTreeMap::<String, Vec<(i64, Option<i64>)>>::new();
        let mut table = BTreeMap::new();
        for n in 0..200 {
            let key = rng.u8(0..5).to_string();
            let rows = records.entry(key.clone()).or_default();
            match rng.u8(0..10) {
                0 | 1 => {
                    table.remove(&key);
                    app.delete(PRICES, key);
                }
                2 | 3 => {
                    if n % 3 != 0 {
                        for (_, p) in rows {
                            p.get_or_insert(n);
                        }
                    }
                    table.insert(key.clone(), n);
                    app.send(PRICES, key, n);
                }
                _ => {
                    rows.push((n, table.get(&key).copied()));
                    app.send(ITEMS, key, n);
                }
            }
        }
        let mut want = Vec::new();
        for (key, rows) in records {
            for (v, p) in rows {
                let Some(p) = p else { break };
                want.push((key.clone(), v + 1000 * p));
            }
        }
        let mut got = app.received(OUT);
        got.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(got, want, "seed {seed}");
    }
}

#[test]
fn immediate_hit_errors_follow_the_input_policy() {
    const DEAD: Topic<String, i64> = Topic::new("dead");
    for dead_letters in [false, true] {
        let t = Topology::new("app");
        t.on_error(if dead_letters {
            OnError::dead_letters("dead")
        } else {
            OnError::Skip
        });
        let prices = t.table("prices", PRICES);
        t.stream(ITEMS)
            .join(prices.wait_on_miss("pending"), |n, price| n * price)
            .try_map(|total| {
                anyhow::ensure!(total != 10, "bad total");
                Ok(total)
            })
            .to(OUT);
        let mut app = TestDriver::new(t);
        app.send(PRICES, "a", 5);
        let item = Record::new("a", 2).header("id", "first");
        app.send_record(ITEMS, item);
        app.send(ITEMS, "a", 3);
        assert_eq!(app.received(OUT), [("a".into(), 15)]);
        let dead = app.received_records(DEAD);
        assert_eq!(dead.len(), usize::from(dead_letters));
        if dead_letters {
            assert_eq!(dead[0].key(), "a");
            assert_eq!(dead[0].value, 2);
            let headers = &dead[0].headers;
            assert_eq!(headers.text("id"), Some("first"));
            assert_eq!(headers.text("kstreams.error"), Some("bad total"));
            assert_eq!(headers.text("kstreams.topic"), Some("items"));
            assert_eq!(headers.text("kstreams.partition"), Some("0"));
            assert_eq!(headers.text("kstreams.offset"), Some("0"));
        }
    }
}

#[test]
#[should_panic(expected = "failed after answer")]
fn an_async_failure_cannot_dead_letter_the_table_update() {
    let t = Topology::new("app");
    t.on_error(OnError::dead_letters("dead"));
    let prices = t.table("prices", PRICES);
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |v, _| v)
        .map_async(1, (), async |(), v| Ok(v))
        .try_map(|_| anyhow::bail!("failed after answer"))
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send(ITEMS, "a", 1);
    app.send(PRICES, "a", 2);
    app.received(OUT);
}

#[test]
#[should_panic(expected = "release failed")]
fn errors_in_held_output_cannot_be_skipped() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    let prices = t.table("prices", PRICES);
    t.stream(ITEMS)
        .join(prices.wait_on_miss("pending"), |v, _| v)
        .try_map(|_| anyhow::bail!("release failed"))
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send(ITEMS, "a", 1);
    app.send(PRICES, "a", 2);
    app.received(OUT);
}
