//! Whole applications in the simulated world. What a seed does changes with the code, so nothing here depends on
//! what is in a certain one. To look into a failure: `cargo run -p simulation -- --seed N`, with `SIM_TRACE=1` for
//! every step.

use kstreams::runtime::Bug;
use simulation::run::{Options, find_failure, run};

#[test]
fn output_is_correct_after_any_faults() {
    if let Some((seed, e)) = find_failure(0..150, &Options::default()) {
        panic!("seed {seed}: {e:#}");
    }
}

#[test]
fn output_is_correct_without_faults() {
    let options = Options {
        without_faults: true,
        ..Default::default()
    };
    if let Some((seed, e)) = find_failure(0..50, &options) {
        panic!("seed {seed}: {e:#}");
    }
}

#[test]
fn the_same_seed_does_the_same() {
    for seed in 0..10 {
        let [a, b] = [(); 2].map(|()| run(seed, &Options::default()).unwrap());
        assert_eq!(a, b, "seed {seed}");
    }
    let [a, b] = [1, 2].map(|seed| run(seed, &Options::default()).unwrap());
    assert_ne!(a.trace, b.trace);
}

/// Without this, no failures could as well mean that the simulation does not see any.
fn is_found(bug: Bug, seeds: u64) {
    let options = Options {
        bug: Some(bug),
        ..Default::default()
    };
    assert!(find_failure(0..seeds, &options).is_some(), "{bug:?}");
}

#[test]
fn a_commit_before_the_redo_record_is_found() {
    is_found(Bug::CommitBeforeStage, 500);
}

#[test]
fn reading_aborted_records_is_found() {
    is_found(Bug::ReadUncommitted, 500);
}

#[test]
fn dropping_entries_too_early_is_found() {
    is_found(Bug::EvictEarly, 500);
}

#[test]
fn state_that_is_missing_without_a_word_is_found() {
    is_found(Bug::IgnoreMissing, 500);
}

#[test]
#[ignore = "takes many seeds, see dev/simulate.sh"]
fn taking_over_in_the_wrong_order_is_found() {
    is_found(Bug::ProducerFirst, 10_000);
}
