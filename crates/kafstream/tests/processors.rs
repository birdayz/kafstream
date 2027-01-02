//! Processors with state of any shape, and steps with several outputs.

use kafstream::testing::TestDriver;
use kafstream::{
    Context, Json, Key, Map, OnError, Processor, Record, Result, Split, State, Store, Stores,
    Topic, Topology,
};
use serde::{Deserialize, Serialize};

#[derive(Key, Debug, Clone, PartialEq)]
struct User(String);

impl From<&str> for User {
    fn from(name: &str) -> Self {
        User(name.into())
    }
}

#[derive(Json, Serialize, Deserialize, Clone, Debug, PartialEq)]
enum Event {
    Add(String, u64),
    Remove(String),
    Show,
}

#[derive(Stores)]
struct Cart {
    total: State<u64>,
    items: Map<String, u64>,
    #[store(per_partition)]
    busiest: State<u64>,
    /// Carts by their total, for all users.
    #[store(per_partition, name = "ranking")]
    ranking: Map<(u64, String), ()>,
}

#[derive(Split, Debug, PartialEq)]
enum Out {
    Contents(String),
    Largest(String),
    #[allow(dead_code)]
    Never,
}

#[tokio::test]
async fn the_driver_can_wait_for_a_yield() {
    struct Yield;
    impl Processor for Yield {
        type Key = User;
        type In<'a> = u64;
        type Out = u64;
        type State = Cart;

        async fn process(
            &self,
            _: &mut Cart,
            r: Record<User, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            tokio::select! {
                biased;
                () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("lost the wake"),
                () = tokio::task::yield_now() => cx.send(r.value).await,
            }
            Ok(())
        }
    }
    let t = Topology::new("test");
    let input = Topic::<User, u64>::new("in");
    let output = Topic::new("out");
    t.stream(input).process_with(Yield).to(output);
    let mut app = TestDriver::new(t);
    app.send(input, "a", 1u64);
    assert_eq!(app.received(output), [(User::from("a"), 1)]);
}

/// Settings are fields.
struct Carts {
    limit: u64,
}

impl Processor for Carts {
    type Key = User;
    type In<'a> = Event;
    type Out = Out;
    type State = Cart;

    async fn process(
        &self,
        cart: &mut Cart,
        event: Record<User, Self::In<'_>>,
        cx: &mut Context<'_, Out>,
    ) -> Result<()> {
        let user = event.key().0.clone();
        let before = cart.total.unwrap_or(0);
        let mut total = before;
        match event.value {
            Event::Add(item, price) => {
                total += price;
                if let Some(old) = cart.items.get(&item).await {
                    total -= old;
                }
                cart.items.put(&item, price);
            }
            Event::Remove(item) => {
                total -= cart.items.get(&item).await.unwrap_or(&0);
                cart.items.remove(&item);
            }
            Event::Show => {
                let (mut items, mut all) = (cart.items.range(..), Vec::new());
                while let Some((item, price)) = items.next().await {
                    all.push(format!("{item}={}", *price));
                }
                cx.send(Out::Contents(all.join(" "))).await;
                let largest = cart.ranking.range(..).next_back().await;
                let ((total, user), _) = largest.expect("at least this one");
                cx.send(Out::Largest(format!("{user} {total}"))).await;
                return Ok(());
            }
        }
        if total > self.limit {
            anyhow::bail!("{user} wants to spend {total}");
        }
        *cart.total = Some(total);
        cart.ranking.remove(&(before, user.clone()));
        cart.ranking.put(&(total, user), ());
        *cart.busiest.get_or_insert_default() += 1;
        Ok(())
    }
}

const EVENTS: Topic<User, Event> = Topic::new("events");
const CONTENTS: Topic<User, String> = Topic::new("contents");
const LARGEST: Topic<User, String> = Topic::new("largest");
const DEAD: Topic<User, Event> = Topic::new("dead");

fn carts() -> Topology {
    let t = Topology::new("shop");
    t.on_error(OnError::dead_letters(DEAD.name()));
    let OutStreams {
        contents,
        largest,
        never,
    } = t.stream(EVENTS).process_with(Carts { limit: 100 }).split();
    contents.to(CONTENTS);
    largest.to(LARGEST);
    never.ignore();
    t
}

fn add(item: &str, price: u64) -> Event {
    Event::Add(item.into(), price)
}

#[test]
fn a_processor_has_values_maps_and_shared_state() {
    let mut app = TestDriver::new(carts());
    app.send(EVENTS, "ann", add("pen", 3));
    app.send(EVENTS, "ann", add("book", 20));
    app.send(EVENTS, "ben", add("lamp", 50));
    app.send(EVENTS, "ann", add("pen", 4));
    app.send(EVENTS, "ann", Event::Show);
    app.send(EVENTS, "ben", Event::Remove("lamp".into()));
    app.send(EVENTS, "ben", Event::Show);
    let contents = [
        ("ann".into(), "book=20 pen=4".into()),
        ("ben".into(), "".into()),
    ];
    assert_eq!(app.received(CONTENTS), contents);
    let largest = [
        ("ann".into(), "ben 50".into()),
        ("ben".into(), "ann 24".into()),
    ];
    assert_eq!(app.received(LARGEST), largest);
    // The stores are named after the fields, and tools and tests can read them.
    const TOTAL: Store<User, u64> = Store::new("cart.total");
    const ITEMS: Store<(User, String), u64> = Store::new("cart.items");
    const BUSIEST: Store<(), u64> = Store::new("cart.busiest");
    assert_eq!(app.state(TOTAL, "ann"), Some(24));
    assert_eq!(app.state(ITEMS, ("ann".into(), "book".into())), Some(20));
    assert_eq!(app.state(ITEMS, ("ben".into(), "lamp".into())), None);
    assert_eq!(app.state(BUSIEST, ()), Some(5));
}

#[test]
fn errors_of_a_processor_are_handled_like_others() {
    let mut app = TestDriver::new(carts());
    app.send(EVENTS, "ann", add("car", 9000));
    let dead = app.received_records(DEAD);
    assert_eq!(dead.len(), 1);
    let error = dead[0].headers.text("kstreams.error");
    assert_eq!(error, Some("ann wants to spend 9000"));
}

#[test]
fn later_uses_wait_for_the_processor() {
    let t = Topology::new("shop");
    t.on_error(OnError::Skip);
    let events = t.stream(EVENTS);
    let OutStreams {
        contents,
        largest,
        never,
    } = events.clone().process_with(Carts { limit: 100 }).split();
    contents.to(CONTENTS);
    largest.ignore();
    never.ignore();
    events.map(|_| "after".to_string()).to(CONTENTS);
    let mut app = TestDriver::new(t);
    app.send(EVENTS, "ben", add("car", 9000));
    assert!(app.received(CONTENTS).is_empty());
    app.send(EVENTS, "ann", add("book", 20));
    app.send(EVENTS, "ann", Event::Show);
    let got: Vec<_> = app.received(CONTENTS).into_iter().map(|(_, v)| v).collect();
    assert_eq!(got, ["after", "book=20", "after"]);
}

/// The end of the range is not part of it, unless it is asked for.
#[test]
fn ranges_of_a_map() {
    #[derive(Stores)]
    struct Log {
        lines: Map<i64, String>,
    }
    struct Ranges;
    impl Processor for Ranges {
        type Key = String;
        type In<'a> = i64;
        type Out = String;
        type State = Log;
        async fn process(
            &self,
            log: &mut Log,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, String>,
        ) -> Result<()> {
            log.lines.put(&r.value, format!("{}", r.value));
            if r.value == 9 {
                let lines = &log.lines;
                let ranges = [
                    lines.range(..),
                    lines.range(-5..3),
                    lines.range(-5..=3),
                    lines.range(r.value..2),
                ];
                for mut range in ranges {
                    let mut all = Vec::new();
                    while let Some((_, line)) = range.next().await {
                        all.push(line.clone());
                    }
                    cx.send(all.join(" ")).await;
                }
                let (mut range, mut all) = (lines.range(3..), Vec::new());
                while let Some((_, line)) = range.next_back().await {
                    all.push(line.clone());
                }
                cx.send(all.join(" ")).await;
            }
            Ok(())
        }
    }
    const IN: Topic<String, i64> = Topic::new("in");
    const OUT: Topic<String, String> = Topic::new("out");
    let t = Topology::new("app");
    t.stream(IN).process_with(Ranges).to(OUT);
    let mut app = TestDriver::new(t);
    // Keys that start with others.
    for key in ["a", "ab", ""] {
        for n in [3, -7, 5, -5, 0] {
            app.send(IN, key, n);
        }
    }
    app.send(IN, "a", 9);
    let got: Vec<_> = app.received(OUT).into_iter().map(|r| r.1).collect();
    assert_eq!(got, ["-7 -5 0 3 5 9", "-5 0", "-5 0 3", "", "9 5 3"]);
}

#[derive(Stores)]
struct Last {
    value: State<u64>,
}

/// Sends the difference to the value before.
struct Difference;

impl Processor for Difference {
    type Key = String;
    type In<'a> = u64;
    type Out = u64;
    type State = Last;

    async fn process(
        &self,
        last: &mut Last,
        r: Record<String, Self::In<'_>>,
        cx: &mut Context<'_, u64>,
    ) -> Result<()> {
        cx.send(r.value - last.value.unwrap_or(0)).await;
        *last.value = Some(r.value);
        Ok(())
    }
}

const NUMBERS: Topic<String, u64> = Topic::new("numbers");
const RESULT: Topic<String, u64> = Topic::new("result");

#[test]
fn the_same_state_twice_needs_a_name() {
    let twice = |second: Option<&str>| {
        let t = Topology::new("app");
        let once = t.stream(NUMBERS).process_with(Difference);
        match second {
            None => once.process_with(Difference).to(RESULT),
            Some(name) => once.process_as(name, Difference).to(RESULT),
        };
        t
    };
    assert!(problem(twice(None)).contains("\"last.value\""));
    let mut app = TestDriver::new(twice(Some("second")));
    for n in [1u64, 3, 9] {
        app.send(NUMBERS, "a", n);
    }
    let got: Vec<_> = app.received(RESULT).into_iter().map(|r| r.1).collect();
    assert_eq!(got, [1, 1, 4]);
    assert_eq!(
        app.state(Store::<String, u64>::new("second.value"), "a"),
        Some(6)
    );
}

#[test]
fn each_stream_calls_its_own_processor() {
    const OTHER: Topic<String, u64> = Topic::new("other");
    const DELTAS: Topic<String, u64> = Topic::new("deltas");
    let t = Topology::new("app");
    t.stream(NUMBERS).process_with(Difference).to(RESULT);
    t.stream(OTHER).process_as("other", Difference).to(DELTAS);
    let mut app = TestDriver::new(t);
    for (a, b) in [(1u64, 10u64), (3, 40)] {
        app.send(NUMBERS, "a", a);
        app.send(OTHER, "a", b);
    }
    assert_eq!(app.received(RESULT), [("a".into(), 1), ("a".into(), 2)]);
    assert_eq!(app.received(DELTAS), [("a".into(), 10), ("a".into(), 30)]);
}

/// The message with which a topology is refused.
fn problem(t: Topology) -> String {
    let refused =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(TestDriver::new(t))));
    let panic = refused.expect_err("it is not valid");
    panic.downcast_ref::<String>().expect("a message").clone()
}

#[test]
fn every_stream_has_to_end_somewhere() {
    let t = Topology::new("app");
    let numbers = t.stream(NUMBERS);
    numbers.clone().to(RESULT);
    drop(numbers.filter(|n| *n > 5));
    let message = problem(t);
    assert!(
        message.contains("goes nowhere") && message.contains(file!()),
        "{message}"
    );

    // One of the outputs.
    let t = Topology::new("app");
    {
        let outputs = t.stream(EVENTS).process_with(Carts { limit: 1 }).split();
        outputs.contents.to(CONTENTS);
        outputs.never.ignore();
    }
    let message = problem(t);
    assert!(message.contains("the output `Largest`"), "{message}");
    assert_eq!(message.matches("goes nowhere").count(), 1, "{message}");

    // On purpose, or because there is a store.
    let t = Topology::new("app");
    t.stream(NUMBERS).map(|n| n + 1).ignore();
    t.stream(NUMBERS).count("numbers");
    t.stream(NUMBERS).for_each(|_| {});
    TestDriver::new(t);
}
