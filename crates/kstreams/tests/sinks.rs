use kstreams::testing::TestDriver;
use kstreams::{
    ExactlyOnceSink, Result, SinkRecord, SinkTask, SinkWriter, Topic, Topology, Written,
};

struct NeverCalled;

impl ExactlyOnceSink for NeverCalled {
    type Item = SinkRecord<String, u64>;
    type Writer = NeverCalled;

    async fn open(&self, _: SinkTask) -> Result<NeverCalled> {
        panic!("the test driver does not connect to a real sink");
    }
}

impl SinkWriter for NeverCalled {
    type Item = SinkRecord<String, u64>;

    async fn position(&mut self) -> Result<u64> {
        panic!("the test driver does not connect to a real sink");
    }

    async fn write(&mut self, _: u64, _: u64, _: &[Self::Item]) -> Result<Written> {
        panic!("the test driver does not connect to a real sink");
    }
}

#[test]
fn driver_captures_sinks_without_connections() {
    const INPUT: Topic<String, u64> = Topic::new("input");
    let t = Topology::new("test");
    t.stream(INPUT).to_sink("history", NeverCalled);
    t.stream(INPUT)
        .count("counts")
        .to_sink("totals", NeverCalled);
    let mut driver = TestDriver::new(t);
    for value in [7u64, 8, 9] {
        driver.send(INPUT, "a", value);
    }
    let items = driver.received_sink::<String, u64>("history");
    assert_eq!(
        items.iter().map(|r| r.value).collect::<Vec<_>>(),
        [Some(7), Some(8), Some(9)]
    );
    assert!(items.windows(2).all(|w| w[0].timestamp < w[1].timestamp));
    let items = driver.received_sink::<String, u64>("totals");
    assert_eq!(items.len(), 1);
    assert_eq!((&*items[0].key, items[0].value), ("a", Some(3)));
    assert!(driver.received_sink::<String, u64>("history").is_empty());
}

#[test]
#[should_panic(expected = "two sinks have the name \"wrong\"")]
fn a_name_cannot_bind_two_destinations() {
    let t = Topology::new("test");
    t.stream(Topic::new("input")).to_sink("wrong", NeverCalled);
    t.stream(Topic::new("another"))
        .to_sink("wrong", NeverCalled);
    TestDriver::new(t);
}
