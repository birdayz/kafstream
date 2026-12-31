//! Deterministic requests complement random histories: no seed or percentage
//! distribution can leave a mutually supported version unvisited.

use super::*;

#[derive(Debug)]
pub struct Probe {
    pub name: String,
    pub requests: Vec<Request>,
    /// A step must actually send this API and version before it counts.
    pub targets: Vec<(usize, ApiKey, i16)>,
}

#[derive(Debug)]
pub struct Coverage {
    pub versions: Versions,
    pub probes: Vec<Probe>,
    pub skipped: Vec<String>,
}

const APIS: &[ApiKey] = &[
    ApiKey::Produce,
    ApiKey::Fetch,
    ApiKey::ListOffsets,
    ApiKey::Metadata,
    ApiKey::OffsetCommit,
    ApiKey::OffsetFetch,
    ApiKey::FindCoordinator,
    ApiKey::JoinGroup,
    ApiKey::Heartbeat,
    ApiKey::LeaveGroup,
    ApiKey::SyncGroup,
    ApiKey::DescribeGroups,
    ApiKey::ListGroups,
    ApiKey::ApiVersions,
    ApiKey::CreateTopics,
    ApiKey::DeleteTopics,
    ApiKey::DeleteRecords,
    ApiKey::InitProducerId,
    ApiKey::OffsetForLeaderEpoch,
    ApiKey::AddPartitionsToTxn,
    ApiKey::AddOffsetsToTxn,
    ApiKey::EndTxn,
    ApiKey::TxnOffsetCommit,
    ApiKey::CreatePartitions,
    ApiKey::DeleteGroups,
    ApiKey::OffsetDelete,
    ApiKey::ConsumerGroupHeartbeat,
    ApiKey::ConsumerGroupDescribe,
];

fn excluded(api: ApiKey) -> &'static str {
    use ApiKey::*;
    match api {
        SaslHandshake | SaslAuthenticate => {
            "requires authenticated fixture; plaintext comparison does not exercise sign-in"
        }
        WriteTxnMarkers
        | Vote
        | BeginQuorumEpoch
        | EndQuorumEpoch
        | AlterPartition
        | Envelope
        | FetchSnapshot
        | BrokerRegistration
        | BrokerHeartbeat
        | ControllerRegistration
        | AllocateProducerIds
        | AssignReplicasToDirs
        | InitializeShareGroupState
        | ReadShareGroupState
        | WriteShareGroupState
        | DeleteShareGroupState
        | ReadShareGroupStateSummary
        | StreamsGroupTopologyDescriptionUpdate => "not a client API",
        _ => "no generated workload",
    }
}

pub fn coverage(ours: &Capabilities, theirs: &Capabilities) -> Coverage {
    let mut skipped = Vec::new();
    let mut versions = Versions::new();
    let mutual = common(&ours.advertised, &theirs.advertised);
    let mut probes = Vec::new();
    let keys: BTreeSet<_> = ours
        .advertised
        .keys()
        .chain(theirs.advertised.keys())
        .copied()
        .chain(APIS.iter().map(|api| *api as i16))
        .collect();
    for key in keys {
        let Ok(api) = ApiKey::try_from(key) else {
            skipped.push(format!("API {key}: unknown to the codec"));
            continue;
        };
        if !APIS.contains(&api) {
            skipped.push(format!(
                "{api:?}: {} (sim {:?}, real {:?})",
                excluded(api),
                ours.advertised.get(&key),
                theirs.advertised.get(&key)
            ));
            continue;
        }
        let Some(&(lo, hi)) = mutual.get(&key) else {
            skipped.push(format!(
                "{api:?}: no mutual range (sim {:?}, real {:?})",
                ours.advertised.get(&key),
                theirs.advertised.get(&key)
            ));
            continue;
        };
        let (codec_lo, codec_hi) = client_range(api);
        let (low, mut high) = (lo.max(codec_lo), hi.min(codec_hi));
        if api == ApiKey::AddPartitionsToTxn && hi > 3 {
            skipped.push(format!(
                "{api:?} v{}..={hi}: broker-to-broker wire shape",
                lo.max(4)
            ));
        } else if hi > codec_hi {
            skipped.push(format!(
                "{api:?} v{}..={hi}: newer than client codec",
                lo.max(codec_hi + 1)
            ));
        }
        if lo < codec_lo {
            skipped.push(format!(
                "{api:?} v{lo}..={}: no longer in client codec",
                hi.min(codec_lo - 1)
            ));
        }
        if matches!(api, ApiKey::EndTxn | ApiKey::TxnOffsetCommit)
            && high >= 5
            && !(ours.transaction_v2 && theirs.transaction_v2)
        {
            skipped.push(format!(
                "{api:?} v{}..={high}: transaction.version 2 not finalized on both sides",
                low.max(5)
            ));
            high = 4;
        }
        if low <= high {
            versions.insert(key, (low, high));
        }
    }

    for api in APIS.iter().copied() {
        let Some(&(lo, hi)) = versions.get(&(api as i16)) else {
            continue;
        };
        for v in lo..=hi {
            probes.push(version_probe(api, v, &versions));
        }
    }
    feature_probes(&versions, &mut probes, &mut skipped);
    Coverage {
        versions,
        probes,
        skipped,
    }
}

/// Keep the original seed history as a prefix and use a separate deterministic
/// stream for capability-dependent admin and session operations.
pub fn sequence_for(seed: u64, versions: &Versions) -> Vec<Request> {
    let mut history = sequence(seed);
    let r = &mut Rng::with_seed(seed ^ 0x7d36_9bbc_d2e7_0579);
    if r.u8(..4) != 0 {
        return history;
    }
    let group = r.u8(..2);
    let p = part(r);
    let mut options = vec![
        (
            ApiKey::ListGroups,
            Extra::ListGroups {
                state: [None, Some("Stable"), Some("Empty"), Some("bad")][r.usize(..4)],
                kind: [None, Some("Classic"), Some("Consumer")][r.usize(..3)],
            },
        ),
        (
            ApiKey::CreatePartitions,
            Extra::CreatePartitions {
                topic: p.0,
                count: r.i32(0..5),
                validate: r.bool(),
            },
        ),
        (
            ApiKey::DeleteRecords,
            Extra::DeleteRecords {
                part: p,
                offset: r.i64(-2..8),
            },
        ),
        (
            ApiKey::OffsetDelete,
            Extra::DeleteOffsets { group, part: p },
        ),
        (
            ApiKey::OffsetForLeaderEpoch,
            Extra::LeaderEpoch {
                part: p,
                epoch: r.i32(-1..3),
            },
        ),
        (
            ApiKey::FindCoordinator,
            Extra::FindCoordinator {
                group,
                transaction: r.bool(),
            },
        ),
        (
            ApiKey::ConsumerGroupHeartbeat,
            Extra::ConsumerHeartbeat {
                group,
                leave: r.bool(),
            },
        ),
        (
            ApiKey::ConsumerGroupDescribe,
            Extra::ConsumerDescribe { group },
        ),
    ];
    options.retain(|(api, _)| versions.contains_key(&(*api as i16)));
    if let Some((api, extra)) = r.choice(options) {
        let (lo, hi) = versions[&(api as i16)];
        history.push(exact(Ask::Extra(extra), r.i16(lo..=hi)));
    }
    if let Some((lo, hi)) = versions.get(&(ApiKey::Fetch as i16)).copied()
        && lo.max(7) <= hi
        && r.bool()
    {
        let v = r.i16(lo.max(7)..=hi);
        let part = (r.u8(..2), r.i32(..2));
        for step in [
            SessionStep::Open,
            if r.bool() {
                SessionStep::WrongEpoch
            } else {
                SessionStep::Next
            },
            SessionStep::Close,
        ] {
            history.push(exact(Ask::Extra(Extra::FetchSession { part, step }), v));
        }
    }
    history
}

const PART: Part = (0, 0);
const WHO: Who = Who {
    producer: 0,
    epoch: 0,
    stranger: false,
};
const MEMBER: Member = Member {
    member: 0,
    generation: 0,
    stranger: false,
    instance: false,
};

fn init(producer: u8) -> Ask {
    Ask::Init {
        producer,
        known: None,
        timeout_ms: 60_000,
    }
}

fn add_offsets() -> Ask {
    Ask::AddOffsets { who: WHO, group: 0 }
}
fn add_partition() -> Ask {
    Ask::AddPartitions {
        who: WHO,
        parts: vec![PART],
    }
}
fn txn_offset(offset: i64) -> Ask {
    Ask::CommitInTxn {
        who: WHO,
        group: 0,
        part: PART,
        offset,
        member: None,
    }
}
fn end(commit: bool) -> Ask {
    Ask::End { who: WHO, commit }
}
fn produce(who: Option<Who>) -> Ask {
    Ask::Produce {
        who,
        part: PART,
        sequence: 0,
        count: 2,
        acks: -1,
        broken: false,
    }
}
fn commit() -> Ask {
    Ask::Commit {
        group: 0,
        member: None,
        part: PART,
        offset: 1,
        metadata: 3,
    }
}
fn committed(stable: bool) -> Ask {
    Ask::Committed {
        group: 0,
        parts: Some(vec![PART]),
        stable,
    }
}
fn fetch(committed: bool) -> Ask {
    Ask::Fetch {
        part: PART,
        at: At::Start,
        committed,
    }
}
fn join() -> Ask {
    Ask::Join {
        group: 0,
        member: 0,
        new: false,
        stranger: false,
        is_static: false,
        kind: "consumer",
        protocols: vec!["range"],
        session_ms: 45_000,
    }
}
fn sync() -> Ask {
    Ask::Sync {
        group: 0,
        member: MEMBER,
        protocol: Some(("consumer", "range")),
    }
}
fn heartbeat() -> Ask {
    Ask::Heartbeat {
        group: 0,
        member: MEMBER,
    }
}
fn ask(ask: Ask) -> Request {
    Request {
        ask,
        version: LATEST,
    }
}
fn exact(ask: Ask, version: i16) -> Request {
    Request {
        ask,
        version: Version::Exact(version),
    }
}
fn supports(versions: &Versions, api: ApiKey, v: i16) -> bool {
    versions
        .get(&(api as i16))
        .is_some_and(|(lo, hi)| (*lo..=*hi).contains(&v))
}
fn max_at(versions: &Versions, api: ApiKey, ceiling: i16) -> Option<i16> {
    let &(lo, hi) = versions.get(&(api as i16))?;
    let v = hi.min(ceiling);
    (lo <= v).then_some(v)
}

fn version_probe(api: ApiKey, v: i16, versions: &Versions) -> Probe {
    use ApiKey::*;
    let mut requests = Vec::new();
    let group = |requests: &mut Vec<_>| {
        if versions.contains_key(&(JoinGroup as i16)) {
            requests.push(ask(join()));
            if versions[&(JoinGroup as i16)].1 >= 4 {
                requests.push(ask(join()));
            }
        }
    };
    let stable_group = |requests: &mut Vec<_>| {
        group(requests);
        if versions.contains_key(&(SyncGroup as i16)) {
            requests.push(ask(sync()));
        }
    };
    let target = match api {
        Produce => produce(None),
        Fetch => {
            requests.push(ask(produce(None)));
            fetch(false)
        }
        ListOffsets => {
            requests.push(ask(produce(None)));
            Ask::ListOffsets {
                part: PART,
                time: -1,
                committed: false,
            }
        }
        Metadata => Ask::Metadata { topic: 0 },
        OffsetCommit => commit(),
        OffsetFetch => {
            requests.push(ask(commit()));
            committed(false)
        }
        FindCoordinator => Ask::Extra(Extra::FindCoordinator {
            group: 0,
            transaction: false,
        }),
        JoinGroup => join(),
        Heartbeat => {
            stable_group(&mut requests);
            heartbeat()
        }
        LeaveGroup => {
            stable_group(&mut requests);
            Ask::Leave {
                group: 0,
                member: MEMBER,
            }
        }
        SyncGroup => {
            group(&mut requests);
            sync()
        }
        DescribeGroups => {
            stable_group(&mut requests);
            Ask::DescribeGroup { group: 0 }
        }
        ListGroups => {
            stable_group(&mut requests);
            Ask::Extra(Extra::ListGroups {
                state: Some("Stable"),
                kind: Some("Classic"),
            })
        }
        ApiVersions => Ask::Extra(Extra::ApiVersions),
        CreateTopics => Ask::CreateTopic {
            topic: 2,
            partitions: 2,
            replicas: 1,
        },
        DeleteTopics => Ask::DeleteTopic { topic: 1 },
        DeleteRecords => {
            requests.push(ask(produce(None)));
            Ask::Extra(Extra::DeleteRecords {
                part: PART,
                offset: 1,
            })
        }
        InitProducerId => init(2),
        OffsetForLeaderEpoch => {
            requests.push(ask(produce(None)));
            Ask::Extra(Extra::LeaderEpoch {
                part: PART,
                epoch: 0,
            })
        }
        AddPartitionsToTxn => {
            requests.push(ask(init(0)));
            add_partition()
        }
        AddOffsetsToTxn => {
            requests.push(ask(init(0)));
            add_offsets()
        }
        EndTxn => {
            requests.push(ask(init(0)));
            if v < 5 {
                requests.push(ask(add_partition()));
                if let Some(p) = max_at(versions, Produce, 11) {
                    requests.push(exact(produce(Some(WHO)), p));
                }
            } else if supports(versions, Produce, 12) {
                requests.push(exact(produce(Some(WHO)), 12));
            }
            end(true)
        }
        TxnOffsetCommit => {
            requests.push(ask(init(0)));
            if v < 5 {
                requests.push(ask(add_offsets()));
            }
            txn_offset(1)
        }
        CreatePartitions => Ask::Extra(Extra::CreatePartitions {
            topic: 0,
            count: 3,
            validate: false,
        }),
        DeleteGroups => {
            requests.push(ask(commit()));
            Ask::DeleteGroup { group: 0 }
        }
        OffsetDelete => {
            requests.push(ask(commit()));
            Ask::Extra(Extra::DeleteOffsets {
                group: 0,
                part: PART,
            })
        }
        ConsumerGroupHeartbeat => Ask::Extra(Extra::ConsumerHeartbeat {
            group: 0,
            leave: false,
        }),
        ConsumerGroupDescribe => {
            if versions.contains_key(&(ConsumerGroupHeartbeat as i16)) {
                requests.push(ask(Ask::Extra(Extra::ConsumerHeartbeat {
                    group: 0,
                    leave: false,
                })));
            }
            Ask::Extra(Extra::ConsumerDescribe { group: 0 })
        }
        _ => unreachable!("no version probe for {api:?}"),
    };
    let index = requests.len();
    requests.push(exact(target, v));
    // Follow mutations with an observation. Report a failing observation even
    // when the response to the mutation itself was identical.
    match api {
        CreateTopics => requests.push(ask(Ask::Metadata { topic: 2 })),
        DeleteTopics | CreatePartitions => requests.push(ask(Ask::Metadata {
            topic: if api == DeleteTopics { 1 } else { 0 },
        })),
        DeleteRecords | EndTxn => requests.push(ask(fetch(true))),
        OffsetDelete | DeleteGroups => requests.push(ask(committed(false))),
        _ => {}
    }
    Probe {
        name: format!("{api:?} v{v}"),
        requests,
        targets: vec![(index, api, v)],
    }
}

fn feature_probes(versions: &Versions, probes: &mut Vec<Probe>, skipped: &mut Vec<String>) {
    use ApiKey::*;
    if let Some(&(lo, hi)) = versions.get(&(Fetch as i16)) {
        for v in lo.max(7)..=hi {
            let session = |step| exact(Ask::Extra(Extra::FetchSession { part: PART, step }), v);
            let requests = vec![
                session(SessionStep::Open),
                session(SessionStep::WrongEpoch),
                session(SessionStep::Next),
                ask(produce(None)),
                session(SessionStep::Next),
                session(SessionStep::Forget),
                session(SessionStep::Next),
                session(SessionStep::Open),
                session(SessionStep::Close),
                session(SessionStep::Next),
            ];
            let targets = (0..requests.len())
                .filter(|i| *i != 3)
                .map(|i| (i, Fetch, v))
                .collect();
            probes.push(Probe {
                name: format!("fetch session v{v}"),
                requests,
                targets,
            });
        }
    }
    if !max_at(versions, Fetch, i16::MAX).is_some_and(|hi| hi >= 7) {
        skipped.push("fetch sessions: no common Fetch v7+".into());
    }
    if let Some(&(lo, hi)) = versions.get(&(OffsetFetch as i16)) {
        for v in lo.max(8)..=hi {
            let requests = vec![
                ask(commit()),
                exact(Ask::Extra(Extra::FetchOffsetsBatch), v),
            ];
            probes.push(Probe {
                name: format!("batched offset fetch v{v}"),
                requests,
                targets: vec![(1, OffsetFetch, v)],
            });
        }
    }
    if let (Some(m), Some(d)) = (
        max_at(versions, Metadata, i16::MAX).filter(|m| *m >= 12),
        max_at(versions, DeleteTopics, i16::MAX).filter(|d| *d >= 6),
    ) {
        let remember = || ask(Ask::Extra(Extra::RememberTopicId { topic: 0 }));
        let metadata = |id| exact(Ask::Extra(Extra::MetadataById { topic: 0, id }), m);
        let delete = |id| exact(Ask::Extra(Extra::DeleteTopicById { topic: 0, id }), d);
        let mut requests = vec![
            remember(),
            metadata(TopicRef::Current),
            metadata(TopicRef::Unknown),
            delete(TopicRef::Current),
            ask(Ask::CreateTopic {
                topic: 0,
                partitions: 2,
                replicas: 1,
            }),
            metadata(TopicRef::Saved),
            delete(TopicRef::Saved),
            metadata(TopicRef::Current),
        ];
        let mut targets = vec![
            (1, Metadata, m),
            (2, Metadata, m),
            (3, DeleteTopics, d),
            (5, Metadata, m),
            (6, DeleteTopics, d),
            (7, Metadata, m),
        ];
        if let Some(v) = max_at(versions, Fetch, i16::MAX).filter(|v| *v >= 13) {
            for id in [TopicRef::Saved, TopicRef::Unknown, TopicRef::Current] {
                targets.push((requests.len(), Fetch, v));
                requests.push(exact(Ask::Extra(Extra::FetchById { part: PART, id }), v));
            }
        } else {
            skipped.push("fetch by topic ID: requires common Fetch v13+".into());
        }
        if let Some(v) = max_at(versions, Produce, i16::MAX).filter(|v| *v >= 13) {
            for id in [TopicRef::Saved, TopicRef::Unknown, TopicRef::Current] {
                targets.push((requests.len(), Produce, v));
                requests.push(exact(Ask::Extra(Extra::ProduceById { part: PART, id }), v));
            }
            requests.push(ask(fetch(false)));
        } else {
            skipped.push("produce by topic ID: requires common Produce v13+".into());
        }
        probes.push(Probe {
            name: "topic ID across deletion and recreation".into(),
            requests,
            targets,
        });
    } else {
        skipped.push("topic ID reuse: requires common Metadata v12+ and DeleteTopics v6+".into());
    }
    if [
        (Produce, 12),
        (TxnOffsetCommit, 5),
        (EndTxn, 5),
        (OffsetFetch, 7),
    ]
    .into_iter()
    .all(|(api, v)| supports(versions, api, v))
    {
        let produced = || exact(produce(Some(WHO)), 12);
        let offsets = |offset| exact(txn_offset(offset), 5);
        let stable = || exact(committed(true), 7);
        let requests = vec![
            ask(init(0)),
            produced(),
            offsets(1),
            exact(end(true), 5),
            stable(),
            ask(fetch(true)),
            produced(),
            offsets(2),
            exact(end(false), 5),
            stable(),
            ask(fetch(true)),
            exact(produce(Some(Who { epoch: -1, ..WHO })), 12),
        ];
        let targets = [
            (1, Produce, 12),
            (2, TxnOffsetCommit, 5),
            (3, EndTxn, 5),
            (4, OffsetFetch, 7),
            (6, Produce, 12),
            (7, TxnOffsetCommit, 5),
            (8, EndTxn, 5),
            (9, OffsetFetch, 7),
            (11, Produce, 12),
        ]
        .into();
        probes.push(Probe {
            name: "transaction V2 commit, abort and stale producer epoch".into(),
            requests,
            targets,
        });
    } else {
        skipped.push("transaction V2 history: requires finalized transaction.version 2 and common Produce v12, TxnOffsetCommit v5, EndTxn v5 and OffsetFetch v7".into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probes_use_exact_mutual_client_versions() {
        use ApiKey::*;
        let caps = |available: &[(ApiKey, i16, i16)], transaction_v2| Capabilities {
            advertised: available
                .iter()
                .map(|(k, lo, hi)| (*k as i16, (*lo, *hi)))
                .collect(),
            transaction_v2,
        };
        let ours = caps(
            &[(AddPartitionsToTxn, 0, 5), (Fetch, 4, 18), (EndTxn, 0, 5)],
            true,
        );
        let theirs = caps(
            &[(AddPartitionsToTxn, 1, 5), (Fetch, 8, 12), (EndTxn, 3, 5)],
            false,
        );
        let plan = coverage(&ours, &theirs);
        assert_eq!(plan.versions[&(AddPartitionsToTxn as i16)], (1, 3));
        assert_eq!(plan.versions[&(Fetch as i16)], (8, 12));
        assert_eq!(plan.versions[&(EndTxn as i16)], (3, 4));
        for (&key, &(lo, hi)) in &plan.versions {
            for version in lo..=hi {
                let probes: Vec<_> = plan
                    .probes
                    .iter()
                    .filter(|p| {
                        p.name == format!("{:?} v{version}", ApiKey::try_from(key).unwrap())
                    })
                    .collect();
                assert_eq!(probes.len(), 1);
                let probe = probes[0];
                let (i, api, v) = probe.targets[0];
                assert_eq!(
                    (api as i16, v, probe.requests[i].version),
                    (key, version, Version::Exact(version))
                );
            }
        }
        assert!(plan.skipped.iter().any(|s| s.contains("broker-to-broker")));
        assert!(plan.skipped.iter().any(|s| s.contains("not finalized")));
    }
}
