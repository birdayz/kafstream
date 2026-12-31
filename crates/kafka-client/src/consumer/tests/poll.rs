//! Kafka 4.1.1 fetch tests that need both the subscription and the fetch queue.

use super::*;
use crate::fetcher::ManualFetch;

fn reading(partitions: &[i32]) -> (Rig, Reader, ManualFetch) {
    let mut rig = Rig::new(config(), RebalanceProtocol::Cooperative);
    rig.subscribe(&["t"]);
    let parts = set(partitions.iter().map(|p| tp("t", *p)));
    rig.core.subscriptions.assign_from_group(parts.clone());
    for tp in parts {
        rig.seek(&tp, 0);
    }
    let (broker, queue) = ManualFetch::new();
    let mut reader = Reader::new(queue, 4);
    reader.follow(&rig.core.subscriptions);
    (rig, reader, broker)
}

/// Java: KafkaConsumerTest.verifyNoCoordinatorLookupForManualAssignmentWithOffsetCommit
#[test]
fn a_manual_assignment_can_resume_and_commit_without_joining() {
    for group_protocol in [GroupProtocol::Classic, GroupProtocol::Consumer] {
        let mut rig = Rig::new(
            ConsumerConfig {
                group_protocol,
                enable_auto_commit: Some(false),
                ..ConsumerConfig::group(GROUP)
            },
            RebalanceProtocol::Eager,
        );
        let part = tp("t", 0);
        rig.assign(std::slice::from_ref(&part));
        let unavailable = Error::broker("FindCoordinator", ResponseError::CoordinatorNotAvailable);
        rig.lookups.push_back(Err(unavailable));
        rig.poll().unwrap();
        assert_eq!(rig.position(&part), None);
        rig.prepare("FetchOffsets", offsets_response(&part, None, 50.into()));
        rig.sleep(2 * BACKOFF);
        rig.poll().unwrap();
        assert_eq!(
            rig.sent,
            ["FindCoordinator", "FindCoordinator", "FetchOffsets"]
        );
        let (mut broker, queue) = ManualFetch::new();
        let mut reader = Reader::new(queue, 5);
        reader.follow(&rig.core.subscriptions);
        assert_eq!(broker.send(), [(0, 50)]);
        broker.reply(Ok(5));
        let records = reader.take(&mut rig.core).unwrap().unwrap();
        assert_eq!(records.len(), 5);
        assert_eq!(records.partitions().len(), 1);
        assert_eq!(records.partitions()[0].next.offset, 55);
        assert_eq!(rig.position(&part), Some(55));

        let consumed = rig.core.subscriptions.all_consumed();
        assert_eq!(consumed[&part].offset, 55);
        rig.check(
            "Commit",
            |order| {
                let Order::Commit(request) = order else {
                    unreachable!()
                };
                assert_eq!(request.generation_id_or_member_epoch, -1);
                assert!(request.member_id.is_empty());
                assert_eq!(request.topics[0].partitions[0].committed_offset, 55);
            },
            commit_response(&part, None),
        );
        rig.commit_for(consumed, LONG).unwrap().unwrap();
        rig.prepare("FetchOffsets", offsets_response(&part, None, 55.into()));
        let committed = rig
            .committed(std::slice::from_ref(&part), LONG)
            .unwrap()
            .unwrap();
        assert_eq!(committed[&part], Some(55.into()));
        assert_eq!(&rig.sent[3..], ["Commit", "FetchOffsets"]);
    }
}

#[derive(Clone, Copy)]
enum Pending {
    Revocation,
    Assignment,
    Reset,
}

impl Pending {
    fn mark(self, rig: &mut Rig, p: i32) {
        let state = &mut rig.core.subscriptions;
        let part = tp("t", p);
        match self {
            Self::Revocation => state.mark_pending_revocation(&set([part])),
            Self::Assignment => state.assign_awaiting_callback(state.assigned(), &set([part])),
            Self::Reset => state.request_default_reset(&part).unwrap(),
        }
    }
}

/// Java: FetcherTest.testInflightFetchOnPendingPartitions, FetchRequestManagerTest.testInflightFetchOnPendingPartitions
/// Java: FetchRequestManagerTest.testInflightFetchResultNotProcessedForPartitionsAwaitingCallbackCompletion
/// Java: FetcherTest.testFetchingPendingPartitions, FetchRequestManagerTest.testFetchingPendingPartitions
/// Java: FetchRequestManagerTest.testFetchResultNotProcessedForPartitionsAwaitingCallbackCompletion
#[test]
fn pending_partitions_do_not_supply_records() {
    for pending in [Pending::Revocation, Pending::Assignment] {
        for in_flight in [false, true] {
            let (mut rig, mut reader, mut broker) = reading(&[0]);
            let part = tp("t", 0);
            assert_eq!(broker.send(), [(0, 0)]);
            let at = if in_flight {
                0
            } else {
                broker.reply(Ok(4));
                assert_eq!(reader.take(&mut rig.core).unwrap().unwrap().len(), 4);
                4
            };
            pending.mark(&mut rig, 0);
            reader.follow(&rig.core.subscriptions);
            if in_flight {
                broker.reply(Ok(4));
            }
            assert!(reader.take(&mut rig.core).unwrap().is_none());
            assert_eq!(rig.position(&part), Some(at));
            assert!(broker.send().is_empty());
            if matches!(pending, Pending::Assignment) {
                rig.core
                    .subscriptions
                    .enable_awaiting_callback(&set([part.clone()]));
                reader.follow(&rig.core.subscriptions);
                assert_eq!(broker.send(), [(0, at)]);
                broker.reply(Ok(4));
                let records = reader.take(&mut rig.core).unwrap().unwrap();
                assert_eq!(records.iter().next().unwrap().unwrap().offset, at);
                assert_eq!(rig.position(&part), Some(at + 4));
            }
        }
    }
}

/// Java: FetchRequestManagerTest.testFetchRequestWithBufferedPartitionPendingRevocation
/// Java: FetchRequestManagerTest.testFetchRequestWithBufferedPartitionPendingAssignment
/// Java: FetchRequestManagerTest.testFetchRequestWithBufferedPartitionResetOffset
#[test]
fn a_buffered_but_unfetchable_partition_does_not_block_others() {
    for pending in [Pending::Revocation, Pending::Assignment, Pending::Reset] {
        let (mut rig, mut reader, mut broker) = reading(&[0, 1]);
        assert_eq!(broker.send(), [(0, 0), (1, 0)]);
        broker.reply(Ok(4));
        let first = reader.take(&mut rig.core).unwrap().unwrap();
        assert_eq!(first.len(), 4);
        assert!(first.iter().all(|r| r.unwrap().partition == 0));
        pending.mark(&mut rig, 1);
        reader.follow(&rig.core.subscriptions);
        assert!(reader.take(&mut rig.core).unwrap().is_none());
        assert_eq!(broker.send(), [(0, 4)]);
        broker.reply(Ok(1));
        let next = reader.take(&mut rig.core).unwrap().unwrap();
        assert_eq!(next.len(), 1);
        let r = next.iter().next().unwrap().unwrap();
        assert_eq!((r.partition, r.offset), (0, 4));
    }
}

/// Java: FetchCollectorTest.testCollectFetchInitializationOffsetOutOfRangeErrorWithOffsetReset
#[test]
fn out_of_range_requests_a_reset_without_advancing() {
    let (mut rig, mut reader, mut broker) = reading(&[0]);
    let part = tp("t", 0);
    rig.seek(&part, 42);
    reader.follow(&rig.core.subscriptions);
    assert_eq!(broker.send(), [(0, 42)]);
    broker.reply(Err(ResponseError::OffsetOutOfRange));
    assert!(reader.take(&mut rig.core).unwrap().is_none());
    assert!(rig.core.failures.is_empty());
    assert!(rig.core.subscriptions.is_reset_needed(&part).unwrap());
    assert!(rig.core.subscriptions.all_consumed().is_empty());
}
