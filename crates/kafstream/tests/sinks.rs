use kafstream::testing::TestDriver;
use kafstream::{
    AtLeastOnceSink, Delivery, ExactlyOnceSink, Failed, Result, SinkRecord, SinkTask, SinkWriter,
    Topic, Topology, Written,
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

struct Service;

impl AtLeastOnceSink for Service {
    type Item = SinkRecord<String, u64>;

    async fn write(&self, _: &[Delivery<Self::Item>]) -> Result<Vec<Failed>> {
        panic!("the test driver does not connect to a real sink");
    }
}

#[test]
fn a_loose_sink_has_a_topic_in_front_of_it() {
    const INPUT: Topic<String, u64> = Topic::new("input");
    let t = Topology::new("test");
    let table = t.table("table", INPUT);
    table.to_at_least_once("newest", Service);
    table.to_at_least_once("newest-direct", Service).direct();
    t.stream(INPUT).to_at_least_once("all", Service);
    drop(table);
    let mut driver = TestDriver::new(t);
    driver.send(INPUT, "a", 1u64);
    driver.send(INPUT, "a", 2u64);
    driver.send(INPUT, "b", 3u64);
    driver.delete(INPUT, "b");
    for name in ["newest", "newest-direct"] {
        let items = driver.received_sink::<String, u64>(name).into_iter();
        let items: Vec<_> = items.map(|r| (r.key, r.value)).collect();
        let want = [("a".to_string(), Some(2)), ("b".to_string(), None)];
        assert_eq!(items, want, "{name}");
    }
    let items = driver.received_sink::<String, u64>("all").into_iter();
    let items: Vec<_> = items.map(|r| r.value).collect();
    assert_eq!(items, [Some(1), Some(2), Some(3)]);
    let topic = Topic::<String, u64>::new("test-all-repartition");
    assert_eq!(driver.received(topic).len(), 3);
    let topic = Topic::<String, u64>::new("test-newest-direct-repartition");
    assert!(driver.received(topic).is_empty());
}
