//! The checks of histories notice when something is wrong: each of these changes a history or a log that is right.

use std::time::Duration;

use kafka_sim::check::{self, BOUND, Property};
use kafka_sim::history::{Content, Entry, Event, Logs, Outcome as End, Tp, What};
use kafka_sim::run::{Outcome, run};
use kafka_sim::workload::{Plan, Role};

/// A run in which everything happens that the checks are about, and nothing goes wrong.
fn good() -> Outcome {
    let has_all = |p: &Plan| {
        let writes = |c: &kafka_sim::workload::Client| matches!(&c.role, Role::Batches(b) if b.transactional && b.steps.iter().all(|s| s.cancel.is_none()));
        let reads = |c: &kafka_sim::workload::Client| matches!(c.role, Role::Reader(_));
        let works = |c: &kafka_sim::workload::Client| matches!(c.role, Role::Worker(_));
        let plain = |c: &kafka_sim::workload::Client| matches!(&c.role, Role::Batches(b) if !b.transactional);
        p.clients.iter().any(writes)
            && p.clients.iter().any(plain)
            && p.clients.iter().any(reads)
            && p.clients.iter().filter(|c| works(c)).count() > 1
    };
    let mut plans = (0..).map(Plan::new).filter(|p| !p.has_faults());
    let useful = |o: &Outcome| {
        let has = |f: &dyn Fn(&What) -> bool| o.events.iter().any(|e| f(&e.what));
        let aborted = o.logs.parts.values().flatten().any(|e| !e.committed);
        assert_eq!(o.violations, [], "it has to be right");
        let single = |w: &What| matches!(w, What::Write { txn: None, .. });
        aborted
            && has(&single)
            && has(&|w| matches!(w, What::Read { .. }))
            && has(&|w| matches!(w, What::Assigned { parts, .. } if !parts.is_empty()))
            && has(&|w| matches!(w, What::End { commit: true, offsets, .. } if !offsets.is_empty()))
            && !o.logs.groups.is_empty()
    };
    let mut runs = std::iter::from_fn(|| plans.find(has_all)).map(|p| run(&p));
    runs.find(useful).expect("there are enough")
}

/// Changes a right run, and returns what the checks find.
fn found(change: impl FnOnce(&mut Vec<Event>, &mut Logs)) -> Vec<Property> {
    let Outcome {
        mut events,
        mut logs,
        ..
    } = good();
    assert_eq!(check::all(&events, &logs), []);
    change(&mut events, &mut logs);
    let mut all: Vec<_> = (check::all(&events, &logs).iter())
        .map(|v| v.property)
        .collect();
    all.sort();
    all.dedup();
    all
}

/// The log of the first partition with committed records of the writers.
fn log(events: &[Event], logs: &mut Logs) -> Vec<Entry> {
    let acked = |id| {
        events
            .iter()
            .any(|e| matches!(e.what, What::Acked(i, _) if Some(i) == id))
    };
    let good = |l: &&Vec<Entry>| l.iter().filter(|e| e.committed && acked(e.id)).count() > 3;
    logs.parts
        .values()
        .find(good)
        .expect("somebody writes")
        .clone()
}

fn change_log(events: &[Event], logs: &mut Logs, change: impl FnOnce(&mut Vec<Entry>)) {
    let old = log(events, logs);
    let part = logs.parts.values_mut().find(|l| **l == old);
    change(part.expect("just found"));
}

fn at(events: &[Event], is: impl Fn(&What) -> bool) -> usize {
    let found = events.iter().position(|e| is(&e.what));
    found.expect("it happens")
}

#[test]
fn a_lost_record_is_found() {
    let found = found(|e, l| {
        change_log(e, l, |log| {
            log.remove(1);
        })
    });
    assert!(found.contains(&Property::Acknowledged), "{found:?}");
}

#[test]
fn a_record_that_is_there_twice_is_found() {
    let found = found(|e, l| {
        change_log(e, l, |log| {
            let again = Entry {
                offset: 1 << 40,
                ..log[0]
            };
            log.push(again);
        });
    });
    assert!(found.contains(&Property::Acknowledged), "{found:?}");
}

#[test]
fn a_wrong_order_is_found() {
    let found = found(|e, l| {
        change_log(e, l, |log| {
            // Of the same producer, so next to each other in one batch.
            let i = (1..log.len()).find(|i| log[i - 1].id.map(|n| n + 1) == log[*i].id);
            let i = i.expect("batches have more than one");
            (log[i - 1].id, log[i].id) = (log[i].id, log[i - 1].id);
        });
    });
    assert!(found.contains(&Property::Acknowledged), "{found:?}");
}

fn ordered_log(once: bool, log: &[u64], offsets: [i64; 2]) -> Vec<check::Violation> {
    let to = Tp(0, 0);
    let producer = 0;
    let event = |what| Event {
        at: Duration::ZERO,
        client: 0,
        what,
    };
    let write = |id| {
        event(What::Write {
            producer,
            txn: None,
            to,
            id,
            source: None,
        })
    };
    let events = [
        event(What::Producer {
            producer,
            once,
            ordered: true,
            sure: true,
        }),
        write(1),
        write(2),
        event(What::Acked(1, Some(offsets[0]))),
        event(What::Acked(2, Some(offsets[1]))),
    ];
    let mut logs = Logs::default();
    logs.parts.insert(
        to,
        log.iter()
            .enumerate()
            .map(|(offset, id)| Entry {
                id: Some(*id),
                offset: offset as i64,
                committed: true,
            })
            .collect(),
    );
    check::all(&events, &logs)
}

#[test]
fn a_retried_batch_keeps_the_order_of_its_records() {
    let records = [1, 2, 1, 2];
    assert!(ordered_log(false, &records, [2, 3]).is_empty());
    let duplicates = ordered_log(true, &records, [2, 3]);
    assert!(
        duplicates
            .iter()
            .any(|e| e.property == Property::Acknowledged && e.what.contains("at 0 and 2"))
    );
}

#[test]
fn reordered_first_appearances_are_found() {
    let errors = ordered_log(false, &[2, 1, 1, 2], [2, 3]);
    assert!(
        errors.iter().any(
            |e| e.property == Property::Acknowledged && e.what.contains("has record 1 after 2")
        )
    );
}

#[test]
fn reordered_acknowledged_offsets_are_found() {
    let errors = ordered_log(false, &[1, 2, 1], [2, 1]);
    assert!(errors.iter().any(|e| e.property == Property::Acknowledged && e.what.contains("acknowledged offset")));
}

#[test]
fn a_changed_record_is_found() {
    let found = found(|e, l| change_log(e, l, |log| log[0].id = None));
    assert!(found.contains(&Property::Acknowledged), "{found:?}");
    for id in 0..20 {
        let c = Content::new(id, 40);
        let read = |key: Option<&[u8]>, value: &[u8]| Content::id(key, Some(value), None);
        assert_eq!(read(c.key.as_deref(), &c.value), Some(id));
        for i in 0..c.value.len() {
            let mut wrong = c.value.clone();
            wrong[i] ^= 1;
            assert_ne!(read(c.key.as_deref(), &wrong), Some(id), "byte {i}");
        }
        assert_eq!(read(Some(b"other"), &c.value), None);
    }
}

#[test]
fn a_record_without_an_answer_is_found() {
    let found = found(|events, _| {
        let written = at(events, |w| matches!(w, What::Write { txn: None, .. }));
        let What::Write { id, .. } = events[written].what else {
            unreachable!()
        };
        events.retain(
            |e| !matches!(e.what, What::Acked(i, _) | What::Unknown(i) | What::Refused(i) if i == id),
        );
    });
    assert_eq!(found, [Property::AtMostOnce]);
}

#[test]
fn a_transaction_in_part_is_found() {
    let found = found(|events, logs| {
        // One that has more than one record.
        let committed = events.iter().find_map(|e| match e.what {
            What::Ended {
                txn,
                commit: true,
                outcome: End::Ok,
            } => {
                let of = events.iter().filter_map(|e| match e.what {
                    What::Write {
                        txn: Some(t), id, ..
                    } if t == txn => Some(id),
                    _ => None,
                });
                let of: Vec<_> = of.collect();
                (of.len() > 1).then(|| of[0])
            }
            _ => None,
        });
        for e in logs.parts.values_mut().flatten() {
            e.committed &= e.id != committed;
        }
    });
    assert!(found.contains(&Property::Transactions), "{found:?}");
}

#[test]
fn an_aborted_record_that_is_visible_is_found() {
    let found = found(|_, logs| {
        let all = logs.parts.values_mut().flatten();
        all.for_each(|e| e.committed = true);
    });
    assert!(found.contains(&Property::Transactions), "{found:?}");
}

#[test]
fn a_reader_that_misses_a_record_is_found() {
    let is_read = |w: &What| matches!(w, What::Read { .. });
    let missed = found(|events, _| drop(events.remove(at(events, is_read))));
    assert!(missed.contains(&Property::Reading), "{missed:?}");
    let twice = found(|events, _| {
        let i = at(events, is_read);
        events.insert(i, events[i].clone());
    });
    assert!(twice.contains(&Property::Reading), "{twice:?}");
    let aborted = found(|_, logs| {
        // The reader has seen something that was not committed.
        let all = logs.parts.values_mut().flatten();
        all.for_each(|e| e.committed = false);
    });
    assert!(aborted.contains(&Property::Reading), "{aborted:?}");
}

#[test]
fn a_group_that_is_ahead_is_found() {
    let ahead = found(|events, _| {
        for e in events {
            if let What::End { offsets, .. } = &mut e.what
                && let Some(o) = offsets.first_mut()
            {
                o.2 += 1000;
                return;
            }
        }
    });
    assert_eq!(ahead, [Property::Groups]);
    let behind = found(|_, logs| {
        *logs.groups.values_mut().next().expect("there is one") -= 1;
    });
    assert_eq!(behind, [Property::Groups]);
}

#[test]
fn a_result_that_is_missing_is_found() {
    let found = found(|events, logs| {
        let result = events.iter().find_map(|e| match e.what {
            What::Write {
                id,
                source: Some(_),
                ..
            } => Some(id),
            _ => None,
        });
        for log in logs.parts.values_mut() {
            log.retain(|e| e.id != result);
        }
    });
    assert!(found.contains(&Property::Groups), "{found:?}");
}

#[test]
fn two_owners_are_found() {
    let found = found(|events, _| {
        let given = |w: &What| matches!(w, What::Assigned { parts, .. } if !parts.is_empty());
        let mut again = events[at(events, given)].clone();
        again.client += 100;
        events.push(again);
    });
    assert_eq!(found, [Property::Owners]);
}

#[test]
fn somebody_who_waits_too_long_is_found() {
    let slow = found(|events, _| {
        let i = events
            .iter()
            .rposition(|e| matches!(e.what, What::Returned(..)))
            .expect("somebody asks");
        for e in &mut events[i..] {
            e.at += BOUND + Duration::from_secs(1);
        }
    });
    assert_eq!(slow, [Property::GetsOn]);
    let stuck = found(|events, _| {
        let mut last = events.last().expect("there is one").clone();
        last.what = What::Stuck(Vec::new());
        events.push(last);
    });
    assert_eq!(stuck, [Property::GetsOn]);
}

#[test]
fn what_is_left_is_found() {
    for (tasks, connections) in [(1, 0), (0, 1)] {
        let found = found(|events, _| {
            for e in events {
                if let What::Left { .. } = e.what {
                    e.what = What::Left { tasks, connections };
                }
            }
        });
        assert_eq!(found, [Property::NothingLeft]);
    }
}

#[test]
fn a_dropped_producer_does_not_retry_forever() {
    // K-26: a transactional producer is dropped when its host is killed.
    let outcome = kafka_sim::run::twice(&Plan::new(35));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

#[test]
fn an_error_without_a_reason_is_found() {
    let Outcome { mut events, .. } = good();
    assert_eq!(check::no_errors(&events), []);
    let i = at(&events, |w| matches!(w, What::Returned(..)));
    let What::Returned(_, outcome) = &mut events[i].what else {
        unreachable!()
    };
    *outcome = End::Err("for no reason".into());
    assert_eq!(check::no_errors(&events).len(), 1);
}
