//! Random histories (K-26 in `docs/spec`). Many more of them: `cargo run --profile sim -p kafka-sim -- --count 100000 --threads 32`.

use kafka_sim::run::{run, twice};
use kafka_sim::workload::{Plan, Role};

fn seeds(count: u64) -> std::ops::Range<u64> {
    match std::env::var("SEED") {
        Ok(seed) => {
            let seed = seed.parse().expect("a number");
            seed..seed + 1
        }
        Err(_) => 0..count,
    }
}

#[test]
fn generated_sessions_fit_the_broker_defaults() {
    for seed in 0..500 {
        for client in Plan::new(seed).clients {
            let ms = match client.role {
                Role::Worker(w) => w.session_ms,
                Role::Consumer(c) if c.group.is_some() => c.session_ms,
                _ => continue,
            };
            assert!(
                (6_000..=1_800_000).contains(&ms),
                "SEED={seed}: client {} requests {ms} ms",
                client.name
            );
        }
    }
}

/// To see what happened, and with how little it still does: `cargo run -p kafka-sim -- --seed 7`.
#[test]
fn everything_holds_whatever_happens() {
    for seed in seeds(500) {
        if let Some(v) = run(&Plan::new(seed)).violations.first() {
            panic!("SEED={seed}: {v}");
        }
    }
}

/// The broker wrote the first attempt but refused a retry during commit.
#[test]
fn a_failed_retry_does_not_free_an_earlier_append() {
    let outcome = twice(&Plan::new(50488));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

/// The group must finish even when a transaction fails during a cooperative rebalance.
#[test]
fn transactional_consumers_get_on_after_faults() {
    for seed in [33, 387, 686, 886] {
        let outcome = twice(&Plan::new(seed));
        assert!(
            outcome.violations.is_empty(),
            "SEED={seed}: {:?}",
            outcome.violations
        );
    }
}

/// This reader polls one record at a time and sometimes pauses for fifteen seconds.
#[test]
fn a_slow_manual_consumer_finishes_after_backwards_seeks() {
    use kafka_sim::history::What;

    let outcome = twice(&Plan::new(3014));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    let completed = outcome
        .events
        .iter()
        .filter(|e| matches!(e.what, What::Complete(_)));
    assert_eq!(completed.count(), 4);
}

#[test]
fn a_group_drains_its_replay_before_closing() {
    use kafka_sim::history::{Outcome, What};

    let outcome = twice(&Plan::new(19092));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    // The first attempt lands in a rebalance. It must not discharge the replay.
    let mut replies = outcome.events.iter().filter_map(|event| {
        let What::Called(call, name) = &event.what else {
            return None;
        };
        if name != "commit replay" {
            return None;
        }
        Some(
            outcome
                .events
                .iter()
                .find_map(|e| match &e.what {
                    What::Returned(id, result) if id == call => Some(result),
                    _ => None,
                })
                .expect("every replay attempt must return"),
        )
    });
    assert!(matches!(replies.next(), Some(Outcome::Later(_))));
    assert!(matches!(replies.next_back(), Some(Outcome::Ok)));
    assert!(replies.all(|r| matches!(r, Outcome::Later(_))));
}

#[test]
fn a_moved_coordinator_does_not_skip_static_leave() {
    use kafka_sim::history::{Outcome, What};

    let outcome = twice(&Plan::new(39156));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    assert!(outcome.events.iter().any(|e| matches!(
        &e.what, What::Returned(_, Outcome::Err(error))
            if error.contains("TxnOffsetCommit: IllegalGeneration")
    )));
    assert!(outcome.events.iter().any(|e| matches!(
        &e.what, What::Assigned { group, generation, parts }
            if group == "group-1" && *generation > 2 && parts.contains(&kafka_sim::history::Tp(0, 2))
    )));
}

/// A late JoinGroup must not leave the sole simulated owner permanently fenced.
#[test]
fn a_static_application_recovers_after_a_late_join_fences_it() {
    for seed in [2253, 6221] {
        let outcome = twice(&Plan::new(seed));
        assert!(
            outcome.violations.is_empty(),
            "SEED={seed}: {:?}",
            outcome.violations
        );
    }
}

/// The cooperative leader gets its own generation-4 claim back after revoking in generation 5.
#[test]
fn a_late_join_cannot_strand_a_revoked_partition() {
    let outcome = twice(&Plan::new(8266));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

/// A group must recover its assignments after transient topic-level Metadata failures.
#[test]
fn a_consumer_refreshes_metadata_after_a_temporary_denial() {
    let mut failures = Vec::new();
    for seed in [4486, 10350, 13947, 19244] {
        let outcome = twice(&Plan::new(seed));
        if !outcome.violations.is_empty() {
            failures.push((seed, outcome.violations));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A static leader returns to the first assignment after a transient topic-level Metadata error.
#[test]
fn a_transient_metadata_error_cannot_strand_a_static_group_topic() {
    let outcome = twice(&Plan::new(36083));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

#[test]
fn a_denied_empty_static_member_leaves_before_its_next_shift() {
    use kafka_sim::history::{Outcome, What};

    let outcome = twice(&Plan::new(47760));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    let (at, call) = outcome
        .events
        .iter()
        .enumerate()
        .find_map(|(at, event)| match &event.what {
            What::Called(call, name) if name == "leave empty static membership" => {
                Some((at, *call))
            }
            _ => None,
        })
        .expect("the static member has to leave");
    assert!(
        outcome.events[at + 1..]
            .iter()
            .any(|e| { matches!(e.what, What::Returned(id, Outcome::Ok) if id == call) })
    );
}

/// The static leader drops while the topic is hidden. It comes back after access is restored.
#[test]
fn a_dropped_static_member_recovers_on_restart() {
    use kafka_sim::history::{Outcome, What};

    let outcome = twice(&Plan::new(31999));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    let mut restarted = None;
    for event in &outcome.events {
        match &event.what {
            What::Called(call, name) if name == "recover dropped static membership" => {
                restarted = Some(*call);
            }
            What::Returned(call, Outcome::Ok) if restarted == Some(*call) => return,
            _ => {}
        }
    }
    panic!("the new shift did not confirm removal of the old member");
}

/// Every byte on the network and its time.
#[test]
fn the_same_seed_does_the_same() {
    for seed in seeds(100) {
        if let Some(v) = twice(&Plan::new(seed)).violations.first() {
            panic!("SEED={seed}: {v}");
        }
    }
}

/// So that a failure can be repeated after it was written to a file.
#[test]
fn a_plan_can_be_saved() {
    for seed in 0..100 {
        let plan = Plan::new(seed);
        let text = serde_json::to_string(&plan).unwrap();
        assert_eq!(serde_json::from_str::<Plan>(&text).unwrap(), plan);
    }
}

#[test]
fn transactional_offset_rejections_during_rebalance_are_recovered() {
    use kafka_sim::history::{Outcome, What};

    for (seed, client) in [
        (3131, 5),
        (4568, 3),
        (5608, 4),
        (7791, 3),
        (8997, 5),
        (9337, 2),
    ] {
        let plan = Plan::new(seed);
        assert!(!plan.has_faults());
        let run = twice(&plan);
        assert!(
            run.violations.is_empty(),
            "SEED={seed}: {:?}",
            run.violations
        );
        let events: Vec<_> = run
            .events
            .iter()
            .filter(|e| e.client == client)
            .map(|e| &e.what)
            .collect();
        let mut offsets = None;
        let mut witnessed = false;
        for (i, event) in events.iter().enumerate() {
            match event {
                What::Called(call, name) if name == "send offsets" => offsets = Some(*call),
                What::Returned(call, Outcome::Later(error)) if offsets == Some(*call) => {
                    assert!(
                        error.contains("TxnOffsetCommit: IllegalGeneration"),
                        "SEED={seed}: {error}"
                    );
                    assert!(
                        matches!(events.get(i + 1), Some(What::Released { .. })),
                        "SEED={seed}"
                    );
                    let Some(What::Called(leave, name)) = events.get(i + 2) else {
                        panic!("SEED={seed}: no leave")
                    };
                    assert_eq!(name, "leave after transaction failure");
                    assert_eq!(
                        events.get(i + 3).copied(),
                        Some(&What::Returned(*leave, Outcome::Ok)),
                        "SEED={seed}"
                    );
                    witnessed = true;
                }
                _ => {}
            }
        }
        assert!(
            witnessed,
            "SEED={seed}: no transactional offset rejection during rebalance"
        );
    }
}
