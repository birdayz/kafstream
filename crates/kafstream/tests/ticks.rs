//! T-14: use both kinds of shared field, interleaved with fields of a key.

use std::time::Duration;

use kafstream::testing::TestDriver;
use kafstream::{
    Context, Map, OnError, PartitionOf, Processor, Record, Result, State, Store, Stores,
    TickContext, Timestamp, Topic, Topology,
};

const IN: Topic<String, i64> = Topic::new("in");
const OUT: Topic<String, i64> = Topic::new("out");

#[derive(Stores)]
struct Batch {
    own: State<i64>,
    #[store(per_partition)]
    total: State<i64>,
    seen: Map<i64, ()>,
    #[store(per_partition)]
    sent: Map<i64, i64>,
}

// Shared maps have a struct key with a single component (no current-key prefix).
struct TimeKey(i64);
impl kafstream::Key for TimeKey {
    fn schema() -> kafstream::KeySchema {
        kafstream::KeySchema::Struct(vec![i64::schema()])
    }
    fn write_part(&self, out: &mut bytes::BytesMut) {
        self.0.write_part(out);
    }
    fn read_part(input: &mut &[u8]) -> Result<Self> {
        Ok(Self(i64::read_part(input)?))
    }
}

struct Flush(Duration);

impl Processor for Flush {
    type State = Batch;
    type Key = String;
    type In<'a> = i64;
    type Out = i64;

    async fn process(
        &self,
        batch: &mut Batch,
        r: Record<String, Self::In<'_>>,
        _: &mut Context<'_, i64>,
    ) -> Result<()> {
        *batch.own.get_or_insert_default() += r.value;
        batch.seen.put(&r.value, ());
        *batch.total.get_or_insert_default() += r.value;
        Ok(())
    }

    fn tick_every(&self) -> Option<Duration> {
        Some(self.0)
    }

    async fn on_tick(
        &self,
        batch: &mut PartitionOf<Batch>,
        cx: &mut TickContext<'_, String, i64>,
    ) -> Result<()> {
        let total = batch.total.take().unwrap_or_default();
        batch.sent.put(&cx.time().as_millis(), total);
        cx.send("report".into(), total).await;
        Ok(())
    }
}

const TEN: Duration = Duration::from_millis(10);

#[test]
fn a_tick_precedes_the_boundary_record_and_a_jump_ticks_once() {
    let t = Topology::new("app");
    let reports = t
        .stream(IN)
        .timestamp_by(|v| Timestamp::from_millis(*v))
        .process_with(Flush(TEN));
    reports.clone().to(OUT);
    reports.count("counts");
    let mut d = TestDriver::at(t, Timestamp::from_millis(50)).idle_after(Some(Duration::ZERO));
    for value in [9, 10, 10, 4, 43] {
        d.send(IN, "input", value);
    }
    d.advance(Duration::from_millis(45));
    d.advance(Duration::ZERO);
    let got: Vec<_> = d
        .received_records(OUT)
        .into_iter()
        .map(|r| {
            assert_eq!(r.key(), "report");
            (r.timestamp.as_millis(), r.value)
        })
        .collect();
    assert_eq!(got, [(10, 9), (43, 24), (100, 43)]);
    assert_eq!(
        d.state(Store::<String, i64>::new("batch.own"), "input"),
        Some(76)
    );
    assert_eq!(
        d.state(Store::<TimeKey, i64>::new("batch.sent"), TimeKey(43)),
        Some(24)
    );
    assert_eq!(
        d.state(Store::<String, u64>::new("counts"), "report"),
        Some(3)
    );
}

#[test]
fn upstream_ticks_run_first_even_when_a_filter_keeps_nothing() {
    let t = Topology::new("app");
    let s = t
        .stream(IN)
        .filter(|_| false)
        .process_as("first", Flush(TEN));
    s.map(|n| n + 1).process_as("second", Flush(TEN)).to(OUT);
    let mut d = TestDriver::at(t, Timestamp::from_millis(0)).idle_after(Some(Duration::ZERO));
    d.advance(TEN);
    d.send_record(IN, Record::new("input", 5).at(Timestamp::from_millis(20)));
    d.advance(TEN);
    assert_eq!(
        d.received(OUT),
        [("report".into(), 1), ("report".into(), 1)]
    );
}

#[test]
fn invalid_periods_are_rejected_at_startup() {
    for period in [
        Duration::ZERO,
        Duration::from_nanos(1_500_000),
        Duration::MAX,
    ] {
        let t = Topology::new("app");
        t.stream(IN).process_with(Flush(period)).to(OUT);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| TestDriver::new(t))).is_err()
        );
    }
}

#[test]
fn a_tick_error_is_not_a_bad_record() {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    t.stream(IN)
        .process_with(Flush(TEN))
        .try_map(|_| -> Result<i64> { anyhow::bail!("report failed") })
        .to(OUT);
    let mut d = TestDriver::at(t, Timestamp::from_millis(0)).idle_after(Some(Duration::ZERO));
    let panic =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| d.advance(TEN))).unwrap_err();
    let error = panic.downcast_ref::<String>().unwrap();
    for part in [
        "tick",
        "Flush",
        "10 ms",
        "partition 0 of 1",
        "report",
        "report failed",
    ] {
        assert!(error.contains(part), "{error}");
    }
}

/// Sends the values that are due, three per call.
struct Portions;

#[derive(Stores)]
struct Later {
    #[store(per_partition)]
    due: Map<i64, String>,
}

impl Processor for Portions {
    type State = Later;
    type Key = String;
    type In<'a> = i64;
    type Out = i64;

    async fn process(
        &self,
        later: &mut Later,
        r: Record<String, Self::In<'_>>,
        _: &mut Context<'_, i64>,
    ) -> Result<()> {
        later.due.put(&r.value, r.key().clone());
        Ok(())
    }

    fn tick_every(&self) -> Option<Duration> {
        Some(TEN)
    }

    async fn on_tick(
        &self,
        later: &mut PartitionOf<Later>,
        cx: &mut TickContext<'_, String, i64>,
    ) -> Result<()> {
        let now = cx.time().as_millis();
        let mut sent = 0;
        let mut due = later.due.drain(..=now);
        while let Some((time, key)) = due.next().await {
            cx.send(key, time).await;
            sent += 1;
            if sent == 3 {
                cx.again();
                break;
            }
        }
        Ok(())
    }
}

#[test]
fn a_tick_can_be_done_in_portions() {
    let t = Topology::new("app");
    t.stream(IN).process_with(Portions).to(OUT);
    let mut d = TestDriver::at(t, Timestamp::from_millis(0)).idle_after(Some(Duration::ZERO));
    for value in [3, 8, 1, 4, 15, 5, 9, 2, 6] {
        d.send(IN, "input", value);
    }
    let mut sent = |ms| {
        d.advance(Duration::from_millis(ms));
        d.received(OUT).into_iter().map(|r| r.1).collect::<Vec<_>>()
    };
    // Each `send` has taken a millisecond.
    assert_eq!(sent(1), [1, 2, 3, 4, 5, 6, 8, 9]);
    assert!(sent(9).is_empty());
    assert_eq!(sent(1), [15]);
}
