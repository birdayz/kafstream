//! What readers see that do not wait for checkpoints (O-41 to O-47).

use std::collections::BTreeMap;

use anyhow::{Result, ensure};

use crate::Cluster;
use crate::app::{CHANGES, TOTALS};
use crate::kafka::{Raw, Seen};

/// When all input is processed. Ticks can still go on.
pub(crate) fn check(cluster: &Cluster, input: &str, is_table: impl Fn(&str) -> bool) -> Result<()> {
    let partitions = cluster.partitions(input);
    for topic in cluster.topics() {
        // Each task writes to one partition of the others.
        let moves = topic.ends_with("-repartition")
            || ["dead", crate::app::OTHER_KEYS].contains(&&topic[..]);
        if moves || cluster.partitions(&topic) != partitions {
            continue;
        }
        for p in 0..partitions {
            check_partition(cluster, &topic, p, &is_table)?;
        }
    }
    Ok(())
}

fn check_partition(
    cluster: &Cluster,
    topic: &str,
    p: i32,
    is_table: &impl Fn(&str) -> bool,
) -> Result<()> {
    // L-1: the count and its changes use an idempotent producer without transactions.
    if matches!(topic, CHANGES | TOTALS) {
        let all = cluster.raw(topic, p)?;
        ensure!(
            all.iter()
                .all(|r| matches!(r, Raw::Record(id, _) if *id >= 0)),
            "{topic}/{p}: transaction marker or record without producer ID"
        );
        return Ok(());
    }
    // `KStreams.Early.read` in the proofs.
    let (mut sure, mut early) = (Vec::new(), Vec::new());
    let mut last = BTreeMap::new();
    let mut writers = Vec::new();
    for raw in cluster.raw(topic, p)? {
        match raw {
            // The input, which is not written with transactions.
            Raw::Record(-1, _) => return Ok(()),
            Raw::Record(writer, r) => {
                if !writers.contains(&writer) {
                    writers.push(writer);
                }
                last.insert(r.key.clone(), r.clone());
                early.push(r);
            }
            Raw::Marker(true) => sure.append(&mut early),
            Raw::Marker(false) => early.clear(),
        }
    }
    ensure!(
        writers.len() <= 1,
        "{topic}/{p} has {} writers, so others have to wait for them",
        writers.len()
    );
    let committed = cluster.read(topic, p)?;
    let same = |a: &[Seen], b: &[Seen]| a.iter().map(|r| r.offset).eq(b.iter().map(|r| r.offset));
    ensure!(
        same(&sure, &committed),
        "{topic}/{p}: a reader with markers has {} records and {} early ones, and {} are committed",
        sure.len(),
        early.len(),
        committed.len()
    );
    // Tables are repaired after a crash. For streams, only those keep the same keys that do not depend on the order.
    const STREAMS: [&str; 9] = [
        "sales-copy",
        "sales-cents",
        "ticks",
        "ticks-in-portions",
        "windows",
        "windows-large",
        "looked-up",
        "matches",
        "pairs",
    ];
    let is_stream = STREAMS.contains(&topic) || topic.starts_with("out-") && !is_table(topic);
    if is_stream || !early.is_empty() {
        return Ok(());
    }
    let committed: BTreeMap<_, _> = committed.into_iter().map(|r| (r.key.clone(), r)).collect();
    for (key, r) in last {
        // Deleted is the same as never there.
        let want = committed.get(&key).and_then(|r| r.value.as_ref());
        ensure!(
            want == r.value.as_ref(),
            "{topic}/{p}: the last value of {key:?} is {:?} at {}, and {want:?} is committed",
            r.value,
            r.offset
        );
    }
    Ok(())
}
