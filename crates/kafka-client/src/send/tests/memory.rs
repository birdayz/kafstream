//! `BufferPoolTest`
//!
//! A call that stops waiting is a future that is dropped, whether the reason is a timeout or something else.

use std::pin::pin;

use super::super::partitioner::Dice;
use super::super::queues::Grant;
use super::*;

fn memory(total: usize) -> Arc<Memory> {
    let config = ProducerConfig {
        buffer_memory: total,
        ..Default::default()
    };
    Queues::new(config, &crate::ClientConfig::default(), 1).memory
}

/// Memory that is there right now.
fn take(memory: &Arc<Memory>, size: usize) -> Grant {
    let grant = Memory::get(memory, size, || ()).now_or_never();
    grant.expect("nobody has to wait").unwrap()
}

/// Java: BufferPoolTest.testSimple
#[test]
fn memory_comes_back() {
    let (total, size) = (64 * 1024, 1024);
    let memory = memory(total);
    for n in [size, size, 2 * size] {
        let grant = take(&memory, n);
        assert_eq!(memory.free(), total - n);
        drop(grant);
        assert_eq!(memory.free(), total);
    }
}

/// Java: BufferPoolTest.testCantAllocateMoreMemoryThanWeHave
#[test]
fn nobody_waits_for_more_than_there_is() {
    let memory = memory(1024);
    drop(take(&memory, 1024));
    let refused = Memory::get(&memory, 1025, || ()).now_or_never();
    let refused = refused.expect("it does not wait");
    assert!(matches!(refused, Err(Error::TooLarge(_))));
    assert!(!memory.is_exhausted());
}

/// Java: BufferPoolTest.testDelayedAllocation
#[test]
fn whoever_waits_gets_what_others_give_back() {
    let memory = memory(5 * 1024);
    let first = take(&memory, 1024);
    let mut second = pin!(Memory::get(&memory, 5 * 1024, || ()));
    assert!(second.as_mut().now_or_never().is_none());
    drop(first);
    let second = second.now_or_never().expect("there is enough");
    assert!(second.is_ok());
    assert_eq!(memory.free(), 0);
}

/// Java: BufferPoolTest.testCleanupMemoryAvailabilityWaiterOnBlockTimeout
/// Java: BufferPoolTest.testCleanupMemoryAvailabilityWaiterOnInterruption
#[test]
fn whoever_stops_waiting_leaves_nothing_behind() {
    let memory = memory(2);
    let _one = take(&memory, 1);
    let mut first = Box::pin(Memory::get(&memory, 2, || ()));
    let mut second = Box::pin(Memory::get(&memory, 2, || ()));
    assert!((&mut first).now_or_never().is_none());
    assert!((&mut second).now_or_never().is_none());
    assert!(memory.is_exhausted());
    drop(first);
    assert!(memory.is_exhausted());
    drop(second);
    assert!(!memory.is_exhausted());
    assert_eq!(memory.free(), 1);
    drop(take(&memory, 1));
}

/// Java: BufferPoolTest.testStressfulSituation
#[tokio::test]
async fn many_tasks_share_the_memory() {
    const TASKS: usize = 10;
    const SIZE: usize = 1024;
    let total = TASKS / 2 * SIZE;
    let memory = memory(total);
    let dice = Dice::new(1);
    let tasks = (0..TASKS).map(|_| async {
        for _ in 0..50_000 {
            let size = match dice.roll().is_multiple_of(2) {
                true => SIZE,
                false => dice.roll() as usize % total,
            };
            let grant = Memory::get(&memory, size, || ()).await.unwrap();
            if dice.roll().is_multiple_of(2) {
                tokio::task::yield_now().await;
            }
            drop(grant);
        }
    });
    let all = futures::future::join_all(tasks);
    let all = tokio::time::timeout(Duration::from_secs(60), all).await;
    all.expect("nobody waits forever");
    assert_eq!(memory.free(), total);
    assert!(!memory.is_exhausted());
}

/// Java: BufferPoolTest.testLargeAvailableMemory
#[test]
fn there_can_be_more_memory_than_fits_in_32_bits() {
    let (total, size) = (20_000_000_000, 2_000_000_000);
    let memory = memory(total);
    let first = take(&memory, size);
    assert_eq!(memory.free(), 18_000_000_000);
    let second = take(&memory, size);
    assert_eq!(memory.free(), 16_000_000_000);
    drop(first);
    assert_eq!(memory.free(), 18_000_000_000);
    drop(second);
    assert_eq!(memory.free(), total);
}

/// Java: BufferPoolTest.testCloseAllocations
#[test]
fn a_closed_producer_gives_no_memory() {
    let memory = memory(10);
    let grant = take(&memory, 1);
    memory.close();
    let refused = Memory::get(&memory, 1, || ()).now_or_never();
    assert!(refused.expect("it does not wait").is_err());
    drop(grant);
    assert_eq!(memory.free(), 10);
}

/// Java: BufferPoolTest.testCloseNotifyWaiters
#[tokio::test]
async fn closing_wakes_everybody_who_waits() {
    let memory = memory(1);
    let grant = take(&memory, 1);
    let wait = || {
        let memory = memory.clone();
        tokio::spawn(async move { Memory::get(&memory, 1, || ()).await.is_err() })
    };
    let waiting = [wait(), wait()];
    tokio::task::yield_now().await;
    assert!(memory.is_exhausted());
    memory.close();
    for one in waiting {
        assert!(one.await.unwrap());
    }
    assert!(!memory.is_exhausted());
    drop(grant);
}
