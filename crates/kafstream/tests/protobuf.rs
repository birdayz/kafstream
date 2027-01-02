//! Foreign generated types: no application derives, wrappers or generator hooks.
use buffa_types::Timestamp as BuffaTime;
use kafstream::testing::TestDriver;
use kafstream::{Store, Topic, Topology, Value, ValueSchema};
use prost_types::Timestamp as ProstTime;

const INPUT: Topic<String, BuffaTime> = Topic::new("input");
const TOTALS: Store<i64, BuffaTime> = Store::new("totals");
const OUTPUT: Topic<i64, BuffaTime> = Topic::new("output");

#[test]
fn mixed_codecs() {
    let t = Topology::new("mixed");
    t.stream(INPUT)
        .repartition("seconds", |time| time.seconds)
        .aggregate(TOTALS, |sum, time| {
            sum.seconds = time.seconds;
            sum.nanos += time.nanos;
        })
        .to(OUTPUT);
    let mut app = TestDriver::new(t);
    let input = Topic::<String, ProstTime>::new(INPUT.name());
    let output = Topic::<i64, ProstTime>::new(OUTPUT.name());
    for nanos in [5, 7] {
        app.send(input, "key", ProstTime { seconds: 42, nanos });
    }
    assert_eq!(
        app.received(output),
        [(
            42,
            ProstTime {
                seconds: 42,
                nanos: 12
            }
        )]
    );
    assert_eq!(app.state(TOTALS, 42_i64).unwrap().nanos, 12);
}

#[test]
fn join_across_codecs() {
    const EVENTS: Topic<String, ProstTime> = Topic::new("events");
    let t = Topology::new("joined");
    let times = t.table("times", INPUT);
    t.stream(EVENTS)
        .join(&times, |event, time| BuffaTime {
            seconds: event.seconds + time.seconds,
            ..Default::default()
        })
        .to(OUTPUT.with_key(|time| time.seconds));
    let mut app = TestDriver::new(t);
    app.send(
        INPUT,
        "a",
        BuffaTime {
            seconds: 3,
            ..Default::default()
        },
    );
    app.send(
        EVENTS,
        "a",
        ProstTime {
            seconds: 4,
            nanos: 0,
        },
    );
    let output = app.received(OUTPUT);
    assert_eq!(output.len(), 1);
    assert_eq!((output[0].0, output[0].1.seconds), (7, 7));
    app.delete(INPUT, "a");
    app.send(EVENTS, "a", ProstTime::default());
    assert!(app.received(OUTPUT).is_empty());
}

#[test]
fn reduce_and_read_with_the_other_runtime() {
    let t = Topology::new("reduced");
    let out = Topic::<String, BuffaTime>::new("reduced-time");
    t.stream(INPUT)
        .reduce("sum", |mut left, right| {
            left.seconds += right.seconds;
            left
        })
        .to(out);
    let mut app = TestDriver::new(t);
    for seconds in [2, 3] {
        app.send(
            INPUT,
            "a",
            BuffaTime {
                seconds,
                ..Default::default()
            },
        );
    }
    let values = app.table(Topic::<String, ProstTime>::new(out.name()));
    assert_eq!(values["a"].seconds, 5);
}

#[test]
fn same_schema_and_framing() {
    let expected = ValueSchema::Proto("google.protobuf.Timestamp".into());
    assert_eq!(ProstTime::schema(), expected);
    assert_eq!(BuffaTime::schema(), expected);
    let mut bytes = bytes::BytesMut::from(&[0, 0, 0, 0, 7, 0][..]);
    BuffaTime {
        seconds: 42,
        ..Default::default()
    }
    .write(&mut bytes);
    assert_eq!(
        ProstTime::read(ProstTime::bare(&bytes)).unwrap().seconds,
        42
    );
    assert_eq!(
        BuffaTime::read(BuffaTime::bare(&bytes)).unwrap().seconds,
        42
    );
    assert!(BuffaTime::read(&[0x80]).is_err());
}
