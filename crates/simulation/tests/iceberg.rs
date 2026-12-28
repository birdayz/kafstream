//! Random applications that write to Iceberg, with faults (V-28 to V-30 in `docs/spec`).

use simulation::run::{IcebergBug, Options, find_failure, run};

fn options(iceberg_bug: Option<IcebergBug>) -> Options {
    Options {
        iceberg: true,
        iceberg_bug,
        ..Default::default()
    }
}

#[test]
fn tables_are_correct_after_any_faults() {
    if let Some((seed, e)) = find_failure(0..100, &options(None)) {
        panic!("seed {seed}: {e:#}");
    }
}

#[test]
fn the_same_seed_does_the_same() {
    for seed in 0..10 {
        let run = || run(seed, &options(None)).unwrap();
        assert_eq!(run(), run(), "seed {seed}");
    }
}

/// The run has to fail because of this.
fn is_found(bug: IcebergBug, seeds: u64, why: &str) {
    let found = find_failure(0..seeds, &options(Some(bug)));
    let (seed, e) = found.unwrap_or_else(|| panic!("nobody notices {bug:?}"));
    let e = format!("{e:#}");
    assert!(e.contains(why), "seed {seed}: {e}");
}

#[test]
fn an_attempt_saved_too_late_is_found() {
    is_found(IcebergBug::SaveAfterCommit, 50, "before saving it");
}

#[test]
fn ignored_changes_by_others_are_found() {
    is_found(IcebergBug::IgnoreExternal, 50, "ignored external change");
}

#[test]
fn lost_deletions_are_found() {
    is_found(IcebergBug::ReplaceDeleteVector, 1000, "duplicate key");
}

/// The first bug that this simulation has found.
#[test]
fn a_merge_with_old_deletions_is_found() {
    is_found(IcebergBug::OutdatedMerge, 500, "duplicate key");
}

/// `SharedSink.lean::hasty_loses_the_index`. The table stays right, because the index is built again.
#[test]
#[ignore = "takes some thousand seeds"]
fn a_forgotten_attempt_is_found() {
    is_found(IcebergBug::ForgetAttempts, 4000, "lost track");
}

/// `SharedSink.lean::careless_writes_twice`.
#[test]
#[ignore = "takes some hundred seeds"]
fn a_commit_without_the_version_is_found() {
    is_found(IcebergBug::NoVersionCheck, 2000, "");
}

/// The count at the commit is only the second line of defence, so nothing happens without it.
#[test]
fn merges_do_not_rely_on_the_count() {
    let without = options(Some(IcebergBug::NoMergeCountCheck));
    if let Some((seed, e)) = find_failure(0..50, &without) {
        panic!("seed {seed}: {e:#}");
    }
}
