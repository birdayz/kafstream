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
fn a_seed_selects_protocols_for_the_cluster_and_the_group() {
    use kafka_protocol::messages::ApiKey;
    use kafka_sim::faults::What;
    let mut combinations = std::collections::BTreeSet::new();
    let mut heartbeat_fault = false;
    for seed in 0..500 {
        let plan = Plan::new(seed);
        let mut members = plan.clients.iter().filter_map(|client| match &client.role {
            Role::Consumer(c) if c.group.is_some() => Some(c.consumer_protocol),
            _ => None,
        });
        if let Some(protocol) = members.next() {
            assert!(members.all(|other| other == protocol));
            combinations.insert((plan.transaction_v2, protocol));
            heartbeat_fault |= protocol && plan.faults.iter().any(|f| {
                matches!(&f.what, What::Request(rule) if rule.api == Some(ApiKey::ConsumerGroupHeartbeat as i16))
            });
        }
    }
    assert_eq!(combinations.len(), 4);
    assert!(heartbeat_fault);
}

/// K-27: the random histories also refuse what a static member that comes back asks about its group.
#[test]
fn random_faults_refuse_descriptions_of_groups() {
    use kafka_protocol::messages::ApiKey;
    use kafka_sim::faults::What;
    let mut seen = false;
    for seed in 0..500 {
        let mut plan = Plan::new(seed);
        let (calm, all) = (plan.calm_at(), plan.faults.len());
        plan.faults.retain(|f| {
            !matches!(&f.what, What::Request(rule) if rule.api == Some(ApiKey::DescribeGroups as i16))
        });
        if plan.faults.len() < all {
            seen = true;
            // It does not move the end of the others.
            assert_eq!(plan.calm_at(), calm, "{seed}");
        }
    }
    assert!(seen);
}

#[test]
fn a_broker_assigned_group_replays_a_lost_join_answer() {
    use kafka_protocol::messages::ApiKey;
    use kafka_sim::faults::{Fault, Happens, Rule, What, Which};
    use kafka_sim::history;

    let mut plan = Plan::new(1);
    plan.chance = false;
    plan.faults = vec![Fault {
        // For Nth this is the end of the fault window, not the time of the request.
        at: 5000,
        what: What::Request(Rule {
            client: Some(1),
            api: Some(ApiKey::ConsumerGroupHeartbeat as i16),
            which: Which::Nth(1),
            happens: Happens::BreakAnswer(50),
        }),
    }];
    let outcome = twice(&plan);
    assert_eq!(outcome.stats.faults, 1);
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    assert!(outcome.events.iter().any(|e| e.client == 1
        && matches!(
            &e.what, history::What::Assigned { parts, .. } if !parts.is_empty()
        )));
}

#[test]
fn reader_waits_for_the_last_worker_append() {
    use kafka_sim::history::{Tp, What};

    let outcome = twice(&Plan::new(388125));
    let log = &outcome.logs.parts[&Tp(1, 0)];
    let tail: Vec<_> = log
        .iter()
        .rev()
        .filter(|e| e.id.is_some())
        .take(3)
        .collect();
    assert_eq!(tail.len(), 3);
    let complete = outcome
        .events
        .iter()
        .rposition(|e| e.client == 7 && matches!(e.what, What::Complete(_)))
        .unwrap();
    let What::Complete(reader) = outcome.events[complete].what else {
        unreachable!()
    };
    for entry in tail {
        assert!(!entry.committed);
        assert!(outcome.events[..complete].iter().filter(|e| e.client == 7).any(|e| {
            matches!(e.what, What::Read { reader: r, offset, id } if r == reader && offset == entry.offset && id == entry.id)
        }), "missed {entry:?}");
    }
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

#[test]
fn a_slow_member_cannot_commit_as_an_anonymous_producer() {
    use kafka_sim::history::What;
    for seed in [841, 965] {
        let outcome = twice(&Plan::new(seed));
        assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
        assert!(outcome.events.iter().any(|e| e.client == 3
            && matches!(
                &e.what, What::Called(_, name) if name == "leave after transaction failure"
            )));
    }
}

#[test]
fn a_terminal_heartbeat_denial_requires_a_new_consumer() {
    use kafka_sim::history::What;
    let outcome = twice(&Plan::new(4767));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    let mut denied = false;
    for event in outcome.events.iter().filter(|e| e.client == 3) {
        match &event.what {
            What::Failed(reason)
                if reason.contains("ConsumerGroupHeartbeat: GroupAuthorizationFailed") =>
            {
                denied = true
            }
            What::Assigned { parts, .. } if denied && !parts.is_empty() => return,
            _ => {}
        }
    }
    panic!("the denied consumer never rejoined");
}

#[test]
fn a_static_restart_recovers_after_an_unreleased_instance() {
    use kafka_sim::history::What;
    let outcome = twice(&Plan::new(1024));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    let mut restarted = false;
    for e in outcome.events.iter().filter(|e| e.client == 1) {
        match &e.what {
            What::Failed(reason) if reason.contains("UnreleasedInstanceId") => restarted = true,
            What::Assigned { parts, .. } if restarted && !parts.is_empty() => return,
            _ => {}
        }
    }
    panic!("the restarted member never recovered its assignment");
}

#[test]
fn a_heartbeat_can_advance_the_epoch_during_a_transaction() {
    use kafka_sim::history::{Outcome, What};
    // Exercise both orders without fixing which schedule gets the rejection.
    let mut committed = false;
    let mut rejected = false;
    for (seed, client) in [(910, 4), (3009, 3)] {
        let plan = Plan::new(seed);
        assert!(!plan.has_faults());
        let outcome = twice(&plan);
        assert!(
            outcome.violations.is_empty(),
            "{seed}: {:?}",
            outcome.violations
        );
        let mut events = outcome
            .events
            .iter()
            .filter(|e| e.client == client)
            .map(|e| &e.what);
        let mut finished = false;
        while let Some(event) = events.next() {
            match event {
                What::Ended {
                    commit: true,
                    outcome: Outcome::Ok,
                    ..
                } => {
                    committed = true;
                    finished = true;
                }
                What::Returned(_, Outcome::Later(error))
                    if error.contains("TxnOffsetCommit: StaleMemberEpoch") =>
                {
                    assert!(
                        matches!(events.next(), Some(What::Released { .. })),
                        "{seed}"
                    );
                    let Some(What::Called(leave, name)) = events.next() else {
                        panic!("{seed}: no leave after a witnessed member epoch rejection")
                    };
                    assert_eq!(name, "leave after transaction failure");
                    assert_eq!(events.next(), Some(&What::Returned(*leave, Outcome::Ok)));
                    rejected = true;
                    finished = true;
                }
                _ => {}
            }
        }
        assert!(finished, "{seed}: no transaction outcome");
    }
    assert!(committed && rejected);
}

#[test]
fn a_partial_assignment_keeps_its_grant_epoch() {
    use kafka_sim::history::{Tp, What};
    for (seed, part, epoch) in [(5112, Tp(0, 1), 5), (7943, Tp(1, 0), 1)] {
        let outcome = twice(&Plan::new(seed));
        assert!(
            outcome.violations.is_empty(),
            "{seed}: {:?}",
            outcome.violations
        );
        assert!(outcome.events.iter().any(|e| e.client == 4
            && matches!(&e.what, What::Assigned { generation, parts, .. }
                if *generation == epoch && parts.contains(&part))));
    }
}

#[test]
fn a_returning_member_uses_the_cached_topic_id() {
    use kafka_sim::history::{Tp, What};
    let outcome = twice(&Plan::new(276189));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    let mut member = outcome.events.iter().filter(|e| e.client == 3);
    assert!(member.any(
        |e| matches!(&e.what, What::Assigned { generation: 4, parts, .. } if parts.is_empty())
    ));
    // Drain finishes before the next event poll. Leave observes the public assignment
    // even though the application did not consume the queued callback.
    let released = member.find_map(|e| match &e.what {
        What::Released { parts, .. } => Some(parts),
        _ => None,
    });
    assert_eq!(released.map(Vec::as_slice), Some([Tp(0, 2)].as_slice()));
}

#[test]
fn a_dropped_worker_call_is_cancelled() {
    use kafka_sim::history::{Outcome, What};
    use std::collections::BTreeSet;
    let run = twice(&Plan::new(56));
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    // Client 2 loses one partition while sending results for both.
    let mut sends = BTreeSet::new();
    let mut returned = BTreeSet::new();
    let mut cancelled = 0;
    let mut completed = 0;
    for event in run.events.iter().filter(|e| e.client == 2) {
        match &event.what {
            What::Called(call, name) if name == "send results" => {
                sends.insert(*call);
            }
            What::Returned(call, result) if sends.contains(call) => {
                assert!(returned.insert(*call), "duplicate return for {call}");
                match result {
                    Outcome::Cancelled => cancelled += 1,
                    Outcome::Ok => completed += 1,
                    other => panic!("unexpected send result: {other:?}"),
                }
            }
            _ => {}
        }
    }
    assert_eq!(sends, returned);
    assert_eq!(cancelled, 1);
    assert!(completed > 0);
}

#[test]
fn a_dropped_consumer_call_is_cancelled() {
    use kafka_sim::history::{Outcome, What};
    use std::collections::BTreeSet;
    let run = twice(&Plan::new(31));
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    // Client 4 loses its partition while sending transactional offsets.
    let mut sends = BTreeSet::new();
    let mut returned = BTreeSet::new();
    let mut cancelled = 0;
    for event in run.events.iter().filter(|e| e.client == 4) {
        match &event.what {
            What::Called(call, name) if name == "send offsets" => {
                sends.insert(*call);
            }
            What::Returned(call, result) if sends.contains(call) => {
                assert!(returned.insert(*call), "duplicate return for {call}");
                cancelled += usize::from(matches!(result, Outcome::Cancelled));
            }
            _ => {}
        }
    }
    assert_eq!(sends, returned);
    assert_eq!(cancelled, 1);
}

#[test]
fn a_delayed_grant_is_recovered_by_the_application() {
    use kafka_sim::history::{Tp, What};
    let outcome = twice(&Plan::new(7659));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    // Both owners must detect and recover their missing grants.
    for (client, part) in [(4, Tp(0, 2)), (3, Tp(0, 1))] {
        let mut events = outcome.events.iter().filter(|e| e.client == client);
        assert!(events.any(
            |e| matches!(&e.what, What::Failed(reason) if reason.contains("missing assignment"))
        ));
        assert!(
            events
                .any(|e| matches!(&e.what, What::Assigned { parts, .. } if parts.contains(&part)))
        );
    }
}

#[test]
fn a_late_join_cannot_consume_the_assignment() {
    use kafka_sim::history::{Tp, What};
    let outcome = twice(&Plan::new(3165));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    assert!(outcome.events.iter().any(|e| e.client == 3
        && matches!(
            &e.what, What::Assigned { parts, .. } if parts.contains(&Tp(0, 1))
        )));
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

/// Preserve the protocol and fault sequences of the original regressions. They are from before descriptions of groups
/// could be refused, which shifts what happens when.
fn classic(seed: u64) -> Plan {
    use kafka_protocol::messages::ApiKey;
    use kafka_sim::faults::What;
    let mut plan = Plan::with_protocols(seed, false, false);
    plan.faults.retain(|f| {
        !matches!(&f.what, What::Request(rule) if rule.api == Some(ApiKey::DescribeGroups as i16))
    });
    plan
}

/// The broker wrote the first attempt but refused a retry during commit.
#[test]
fn a_failed_retry_does_not_free_an_earlier_append() {
    let outcome = twice(&classic(50488));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

/// The group must finish even when a transaction fails during a cooperative rebalance.
#[test]
fn transactional_consumers_get_on_after_faults() {
    for seed in [33, 387, 686, 886] {
        let outcome = twice(&classic(seed));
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

    let outcome = twice(&classic(3014));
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

    let outcome = twice(&classic(19092));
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
fn a_leader_can_rejoin_after_a_delayed_metadata_refresh() {
    use kafka_sim::history::{Tp, What};

    let outcome = twice(&Plan::new(28989));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    assert!(outcome.events.iter().any(|e| e.client == 3
        && matches!(
            &e.what, What::Assigned { generation, parts, .. }
                if *generation > 1 && parts.contains(&Tp(0, 0))
        )));
}

#[test]
fn a_version_probe_cannot_fence_a_transactional_group_member() {
    use kafka_sim::history::{Outcome, What};

    let outcome = twice(&Plan::new(22561));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
    let mut released = false;
    let mut committed = false;
    for e in outcome.events.iter().filter(|e| e.client == 2) {
        match &e.what {
            What::Failed(reason) | What::Returned(_, Outcome::Err(reason)) => {
                assert!(!reason.contains("ProducerFenced"), "{reason}");
            }
            What::Released { .. } => released = true,
            What::Ended {
                outcome: Outcome::Ok,
                commit: true,
                ..
            } if released => committed = true,
            _ => {}
        }
    }
    assert!(committed);
}

#[test]
fn a_moved_coordinator_does_not_skip_static_leave() {
    use kafka_sim::history::{Outcome, What};

    let outcome = twice(&classic(39156));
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
        let outcome = twice(&classic(seed));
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
    let outcome = twice(&classic(8266));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

/// A group must recover its assignments after transient topic-level Metadata failures.
#[test]
fn a_consumer_refreshes_metadata_after_a_temporary_denial() {
    let mut failures = Vec::new();
    for seed in [4486, 10350, 13947, 19244] {
        let outcome = twice(&classic(seed));
        if !outcome.violations.is_empty() {
            failures.push((seed, outcome.violations));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A static leader returns to the first assignment after a transient topic-level Metadata error.
#[test]
fn a_transient_metadata_error_cannot_strand_a_static_group_topic() {
    let outcome = twice(&classic(36083));
    assert!(outcome.violations.is_empty(), "{:?}", outcome.violations);
}

#[test]
fn a_denied_empty_static_member_leaves_before_its_next_shift() {
    use kafka_sim::history::{Outcome, What};

    let outcome = twice(&classic(47760));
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

    let outcome = twice(&classic(31999));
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
        let plan = classic(seed);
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
