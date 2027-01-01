//! Event time, with the same operators as in a real task.

use std::time::Duration;

use kafstream::testing::TestDriver;
use kafstream::{Record, State, Stream, Timestamp, Topic, Topology};

const A: Topic<String, i64> = Topic::new("a");
const B: Topic<String, i64> = Topic::new("b");
const OUT: Topic<String, i64> = Topic::new("out");

fn report(s: Stream<'_, String, i64>) {
    s.process("times", |_: &mut State<i64>, _, cx| {
        cx.send(cx.time().as_millis());
        Ok(())
    })
    .to(OUT);
}

fn times(d: &mut TestDriver) -> Vec<i64> {
    d.received(OUT).into_iter().map(|(_, time)| time).collect()
}

#[test]
fn an_ignored_extractor_does_not_change_another_read() {
    let t = Topology::new("app");
    t.stream(A)
        .timestamp_by(|_| Timestamp::from_millis(5))
        .ignore();
    report(t.stream(A));
    let mut d = TestDriver::at(t, Timestamp::from_millis(100));
    d.send(A, "k", 1);
    assert_eq!(times(&mut d), [101]);
}

#[test]
fn a_decoding_error_does_not_advance_time() {
    for extract in [false, true] {
        let t = Topology::new("app");
        t.on_error(kafstream::OnError::Skip);
        let s = t.stream(A);
        report(if extract {
            s.timestamp_by(|v| Timestamp::from_millis(*v))
        } else {
            s
        });
        let mut d = TestDriver::at(t, Timestamp::from_millis(100));
        d.send(Topic::<String, String>::new("a"), "k", "x");
        d.send_record(A, Record::new("k", 5).at(Timestamp::from_millis(10)));
        assert_eq!(times(&mut d), [if extract { 5 } else { 10 }]);
    }
}

#[test]
fn time_moves_before_the_record_and_never_back() {
    let t = Topology::new("app");
    report(t.stream(A));
    let mut d = TestDriver::at(t, Timestamp::from_millis(100));
    for ms in [-2, 20, 10, i64::MAX, 35] {
        d.send_record(A, Record::new("k", 1).at(Timestamp::from_millis(ms)));
    }
    d.send(A, "k", 2);
    assert_eq!(times(&mut d), [0, 20, 20, 104, 104, 106]);
}

#[test]
fn the_slowest_partition_counts_even_when_empty() {
    let t = Topology::new("app");
    report(
        t.stream(A)
            .timestamp_by(|v| Timestamp::from_millis(*v))
            .merge(t.stream(B)),
    );
    let mut d = TestDriver::at(t, Timestamp::from_millis(100)).idle_after(None);
    d.send(A, "k", 60);
    d.advance(Duration::from_secs(60));
    d.send(A, "k", 80);
    d.send_record(B, Record::new("k", 1).at(Timestamp::from_millis(75)));
    d.send(B, "k", 2);
    assert_eq!(times(&mut d), [0, 0, 75, 80]);
}

#[test]
fn a_value_sets_both_the_record_and_the_task_time() {
    let t = Topology::new("app");
    report(t.stream(A).timestamp_by(|v| Timestamp::from_millis(*v)));
    let mut d = TestDriver::at(t, Timestamp::from_millis(100));
    for ms in [-1, 25, 12, 300] {
        d.send(A, "k", ms);
    }
    let got: Vec<_> = d
        .received_records(OUT)
        .into_iter()
        .map(|r| (r.timestamp.as_millis(), r.value))
        .collect();
    assert_eq!(got, [(-1, 0), (25, 25), (12, 25), (300, 104)]);
}

#[test]
fn a_written_topic_waits_for_the_commit_and_the_last_record() {
    let t = Topology::new("app");
    t.stream(A)
        .timestamp_by(|v| Timestamp::from_millis(*v))
        .to(B);
    report(t.stream(B));
    let mut d =
        TestDriver::at(t, Timestamp::from_millis(100)).idle_after(Some(Duration::from_millis(20)));
    d.send(A, "k", 60);
    d.send(A, "k", 70);
    let got: Vec<_> = d
        .received_records(OUT)
        .into_iter()
        .map(|r| (r.timestamp.as_millis(), r.value))
        .collect();
    assert_eq!(got, [(60, 0), (70, 0)]);
    d.send(A, "k", 95);
    d.advance(Duration::from_millis(50));
    d.send(A, "k", 10);
    assert_eq!(times(&mut d), [70, 133]);
}

#[test]
fn a_chain_waits_for_every_writer_even_with_idle_time_disabled() {
    const SHARED: Topic<String, i64> = Topic::new("shared");
    const LINK: Topic<String, i64> = Topic::new("link");
    let t = Topology::new("app");
    for input in [A, B] {
        t.stream(input)
            .timestamp_by(|v| Timestamp::from_millis(*v))
            .to(SHARED);
    }
    t.stream(SHARED).to(LINK);
    report(t.stream(LINK));
    let mut d = TestDriver::at(t, Timestamp::from_millis(100)).idle_after(None);
    d.send(A, "k", 90);
    d.advance(Duration::from_secs(60));
    d.send(B, "k", 50);
    assert_eq!(times(&mut d), [0, 0]);
    d.send(B, "k", 120);
    assert_eq!(times(&mut d), [50]);
    d.send(A, "k", 130);
    assert_eq!(times(&mut d), [90]);
}

#[test]
#[should_panic(expected = "timestamp_by")]
fn two_reads_cannot_disagree_about_the_timestamp() {
    let t = Topology::new("app");
    t.stream(A).to(B);
    report(t.stream(A).timestamp_by(|v| Timestamp::from_millis(*v)));
    TestDriver::new(t);
}

#[test]
#[should_panic(expected = "timestamp_by")]
fn a_timestamp_cannot_be_chosen_after_a_map() {
    let t = Topology::new("app");
    t.stream(A)
        .map(|v| v + 1)
        .timestamp_by(|v| Timestamp::from_millis(*v))
        .to(OUT);
    TestDriver::new(t);
}

#[test]
#[should_panic(expected = "timestamp_by")]
fn a_written_topic_cannot_choose_another_timestamp() {
    let t = Topology::new("app");
    t.stream(B)
        .timestamp_by(|v| Timestamp::from_millis(*v))
        .to(OUT);
    t.stream(A).to(B);
    TestDriver::new(t);
}
