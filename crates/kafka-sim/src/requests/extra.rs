//! Requests whose shape depends on negotiated capabilities, or on admin state.

use kafka_protocol::messages::{
    create_partitions_request::CreatePartitionsTopic,
    delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic},
    delete_topics_request::DeleteTopicState,
    fetch_request::ForgottenTopic,
    offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic},
    offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic},
};

use super::*;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TopicRef {
    Current,
    Unknown,
    Saved,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SessionStep {
    Open,
    Next,
    WrongEpoch,
    Forget,
    Close,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Extra {
    ApiVersions,
    FindCoordinator {
        group: u8,
        transaction: bool,
    },
    ListGroups {
        state: Option<&'static str>,
        kind: Option<&'static str>,
    },
    CreatePartitions {
        topic: u8,
        count: i32,
        validate: bool,
    },
    DeleteRecords {
        part: Part,
        offset: i64,
    },
    DeleteOffsets {
        group: u8,
        part: Part,
    },
    FetchOffsetsBatch,
    LeaderEpoch {
        part: Part,
        epoch: i32,
    },
    RememberTopicId {
        topic: u8,
    },
    MetadataById {
        topic: u8,
        id: TopicRef,
    },
    DeleteTopicById {
        topic: u8,
        id: TopicRef,
    },
    FetchById {
        part: Part,
        id: TopicRef,
    },
    ProduceById {
        part: Part,
        id: TopicRef,
    },
    FetchSession {
        part: Part,
        step: SessionStep,
    },
    ConsumerHeartbeat {
        group: u8,
        leave: bool,
    },
    ConsumerDescribe {
        group: u8,
    },
}

#[derive(Clone, Copy)]
pub(super) struct Session {
    id: i32,
    epoch: i32,
}

impl Player {
    fn topic_name(&self, name: &str) -> String {
        name.strip_prefix(&format!("{}-", self.side.run))
            .unwrap_or(name)
            .into()
    }

    fn returned_topic_id(&self, id: Uuid) -> String {
        if id.is_nil() {
            "nil".into()
        } else if let Some((t, _)) = self.ids.iter().find(|(_, known)| **known == id) {
            format!("t{t}")
        } else if let Some((t, _)) = self.saved_ids.iter().find(|(_, known)| **known == id) {
            format!("saved t{t}")
        } else {
            format!("unexpected ID {id}")
        }
    }

    async fn lookup_id(&mut self, topic: u8, id: TopicRef) -> Uuid {
        match id {
            TopicRef::Current => {
                self.leader((topic, 0)).await;
                self.id(topic)
            }
            TopicRef::Unknown => Uuid::from_u128(0xfeed_0123 + u128::from(topic)),
            TopicRef::Saved => self.saved_ids.get(&topic).copied().unwrap_or_default(),
        }
    }

    pub(super) async fn find_coordinator(
        &mut self,
        v: Version,
        keys: &[StrBytes],
        txn: bool,
    ) -> Result<Vec<(i16, String)>, String> {
        let api = ApiKey::FindCoordinator;
        let version = self
            .version(api, v)
            .ok_or_else(|| format!("unavailable: {api:?} version {v}"))?;
        let mut req = FindCoordinatorRequest::default();
        if version >= 1 {
            req.key_type = txn.into();
        }
        if version >= 4 {
            req.coordinator_keys = keys.to_vec();
        } else {
            req.key = keys.first().cloned().unwrap_or_default();
        }
        let any = self.side.broker.clone();
        let addr = |node: BrokerId, host: &StrBytes, port: i32| {
            if node.0 < 0 && host.is_empty() && port == -1 {
                String::new()
            } else {
                format!("{host}:{port}")
            }
        };
        match self.ask_at(&any, api, v, req.into()).await? {
            Some(ResponseKind::FindCoordinator(r)) if version >= 4 => {
                let mut found = Vec::new();
                for key in keys {
                    let Some(c) = r.coordinators.iter().find(|c| &c.key == key) else {
                        return Err(format!(
                            "missing coordinator for {:?}",
                            self.topic_name(key)
                        ));
                    };
                    found.push((c.error_code, addr(c.node_id, &c.host, c.port)));
                }
                if r.coordinators.len() != found.len() {
                    return Err(format!(
                        "expected {} coordinators, got {}",
                        found.len(),
                        r.coordinators.len()
                    ));
                }
                Ok(found)
            }
            Some(ResponseKind::FindCoordinator(r)) => {
                Ok(vec![(r.error_code, addr(r.node_id, &r.host, r.port))])
            }
            _ => unreachable!("an answer to something else"),
        }
    }

    pub(super) async fn extra(&mut self, v: Version, extra: &Extra) -> String {
        self.extra_answer(v, extra).await.unwrap_or_else(|e| e)
    }

    async fn extra_answer(&mut self, v: Version, extra: &Extra) -> Result<String, String> {
        let any = self.side.broker.clone();
        macro_rules! ask {
            ($broker:expr, $api:ident, $req:expr) => {
                match self.ask_at(&$broker, ApiKey::$api, v, $req.into()).await? {
                    Some(ResponseKind::$api(response)) => response,
                    _ => unreachable!("an answer to something else"),
                }
            };
        }
        let answer = match *extra {
            Extra::ApiVersions => {
                let api = ApiKey::ApiVersions;
                let version = self
                    .version(api, v)
                    .ok_or_else(|| format!("unavailable: {api:?} version {v}"))?;
                let r = ask!(any, ApiVersions, api_versions_request(version));
                // The two products intentionally advertise different ranges. This probe
                // checks that the queried version is actually accepted and self-advertised;
                // coverage reports the full advertised ranges separately.
                let advertised = r
                    .api_keys
                    .iter()
                    .filter(|k| {
                        k.api_key == api as i16
                            && (k.min_version..=k.max_version).contains(&version)
                    })
                    .count();
                format!(
                    "{} versions containing v{version}: {advertised}",
                    code(r.error_code)
                )
            }
            Extra::FindCoordinator { group, transaction } => {
                let _ = self.coordinator(&self.group(group).0, false).await;
                let keys = if transaction {
                    vec![self.txn(0).0, self.txn(1).0]
                } else {
                    vec![self.group(group).0, self.group(group + 1).0]
                };
                let matched: Vec<_> = self
                    .find_coordinator(v, &keys, transaction)
                    .await?
                    .into_iter()
                    .map(|(err, addr)| (code(err), self.brokers.values().any(|b| *b == addr)))
                    .collect();
                format!("{matched:?}")
            }
            Extra::ListGroups { state, kind } => {
                // ListGroups is local to each broker. Ask them all and compare
                // the inventory for this run, not the distribution over brokers.
                let mut req = ListGroupsRequest::default();
                if self.version(ApiKey::ListGroups, v) >= Some(4) {
                    req.states_filter = state.map(text).into_iter().collect();
                }
                if self.version(ApiKey::ListGroups, v) >= Some(5) {
                    req.types_filter = kind.map(text).into_iter().collect();
                }
                let prefix = format!("{}-", self.side.run);
                let mut groups = Vec::new();
                let mut errors = Vec::new();
                let brokers: BTreeSet<_> = self.brokers.values().cloned().collect();
                for broker in brokers {
                    let r = ask!(broker, ListGroups, req.clone());
                    if r.error_code != 0 {
                        errors.push(code(r.error_code));
                    }
                    groups.extend(r.groups.into_iter().filter_map(|g| {
                        let name = g.group_id.0.as_str().strip_prefix(&prefix)?;
                        Some((
                            name.to_owned(),
                            g.protocol_type.to_string(),
                            g.group_state.to_string(),
                            g.group_type.to_string(),
                        ))
                    }));
                }
                groups.sort();
                errors.sort();
                format!("{errors:?} {groups:?}")
            }
            Extra::CreatePartitions {
                topic,
                count,
                validate,
            } => {
                let req = CreatePartitionsRequest::default()
                    .with_timeout_ms(10_000)
                    .with_validate_only(validate)
                    .with_topics(vec![
                        CreatePartitionsTopic::default()
                            .with_name(self.topic(topic))
                            .with_count(count),
                    ]);
                let r = ask!(any, CreatePartitions, req);
                let rows: Vec<_> = r
                    .results
                    .into_iter()
                    .map(|t| (self.topic_name(&t.name.0), code(t.error_code)))
                    .collect();
                if !validate && rows.len() == 1 && rows[0].1 == "ok" {
                    self.ready((topic, count - 1))
                        .await
                        .map_err(|e| e.to_string())?;
                }
                format!("{rows:?}")
            }
            Extra::DeleteRecords { part, offset } => {
                let req = DeleteRecordsRequest::default()
                    .with_timeout_ms(10_000)
                    .with_topics(vec![
                        DeleteRecordsTopic::default()
                            .with_name(self.topic(part.0))
                            .with_partitions(vec![
                                DeleteRecordsPartition::default()
                                    .with_partition_index(part.1)
                                    .with_offset(offset),
                            ]),
                    ]);
                let broker = self.leader(part).await;
                let r = ask!(broker, DeleteRecords, req);
                let rows: Vec<_> = r
                    .topics
                    .iter()
                    .flat_map(|t| {
                        t.partitions.iter().map(|p| {
                            (
                                self.topic_name(&t.name.0),
                                p.partition_index,
                                code(p.error_code),
                                p.low_watermark,
                            )
                        })
                    })
                    .collect();
                format!("{rows:?}")
            }
            Extra::DeleteOffsets { group, part } => {
                let id = self.group(group);
                let broker = self.coordinator(&id.0, false).await;
                let req = OffsetDeleteRequest::default()
                    .with_group_id(id)
                    .with_topics(vec![
                        OffsetDeleteRequestTopic::default()
                            .with_name(self.topic(part.0))
                            .with_partitions(vec![
                                OffsetDeleteRequestPartition::default()
                                    .with_partition_index(part.1),
                            ]),
                    ]);
                let r = ask!(broker, OffsetDelete, req);
                let rows: Vec<_> = r
                    .topics
                    .iter()
                    .flat_map(|t| {
                        t.partitions.iter().map(|p| {
                            (
                                self.topic_name(&t.name.0),
                                p.partition_index,
                                code(p.error_code),
                            )
                        })
                    })
                    .collect();
                format!("{} {rows:?}", code(r.error_code))
            }
            Extra::FetchOffsetsBatch => {
                let api = ApiKey::OffsetFetch;
                let Some(version) = self.version(api, v).filter(|v| *v >= 8) else {
                    return Err(format!("unavailable: {api:?} batch version {v}"));
                };
                let primary = self.group(0);
                let broker = self.coordinator(&primary.0, false).await;
                // OffsetFetch batches are sent to a single coordinator. Choose
                // another group it owns, regardless of broker count or hash.
                let mut other = None;
                for g in 1..16 {
                    let group = self.group(g);
                    if self.coordinator(&group.0, false).await == broker {
                        other = Some(group);
                        break;
                    }
                }
                let other = other.ok_or("could not find a second group on this coordinator")?;
                self.leader((0, 0)).await;
                let mut topic =
                    OffsetFetchRequestTopics::default().with_partition_indexes(vec![0, 1]);
                if version >= 10 {
                    topic.topic_id = self.id(0);
                } else {
                    topic.name = self.topic(0);
                }
                let req = OffsetFetchRequest::default()
                    .with_require_stable(true)
                    .with_groups(vec![
                        OffsetFetchRequestGroup::default()
                            .with_group_id(self.group(0))
                            .with_topics(Some(vec![topic])),
                        OffsetFetchRequestGroup::default()
                            .with_group_id(other.clone())
                            .with_topics(None),
                    ]);
                let r = ask!(broker, OffsetFetch, req);
                let mut groups = Vec::new();
                for g in r.groups {
                    let mut partitions = Vec::new();
                    for t in g.topics {
                        let name = if version >= 10 {
                            self.returned_topic_id(t.topic_id)
                        } else {
                            self.topic_name(&t.name.0)
                        };
                        for p in t.partitions {
                            partitions.push((
                                name.clone(),
                                p.partition_index,
                                code(p.error_code),
                                p.committed_offset,
                                p.committed_leader_epoch,
                                p.metadata.map(|m| m.to_string()),
                            ));
                        }
                    }
                    partitions.sort();
                    let name = if g.group_id == other {
                        "other group".to_string()
                    } else {
                        self.topic_name(&g.group_id.0)
                    };
                    groups.push((name, code(g.error_code), partitions));
                }
                groups.sort();
                format!("{groups:?}")
            }
            Extra::LeaderEpoch { part, epoch } => {
                let broker = self.leader(part).await;
                let req = OffsetForLeaderEpochRequest::default()
                    .with_replica_id((-1).into())
                    .with_topics(vec![
                        OffsetForLeaderTopic::default()
                            .with_topic(self.topic(part.0))
                            .with_partitions(vec![
                                OffsetForLeaderPartition::default()
                                    .with_partition(part.1)
                                    .with_leader_epoch(epoch),
                            ]),
                    ]);
                let r = ask!(broker, OffsetForLeaderEpoch, req);
                let rows: Vec<_> = r
                    .topics
                    .iter()
                    .flat_map(|t| {
                        t.partitions.iter().map(|p| {
                            (
                                self.topic_name(&t.topic.0),
                                p.partition,
                                code(p.error_code),
                                p.leader_epoch,
                                p.end_offset,
                            )
                        })
                    })
                    .collect();
                format!("{rows:?}")
            }
            Extra::RememberTopicId { topic } => {
                let id = self.lookup_id(topic, TopicRef::Current).await;
                if self.ids.get(&topic) != Some(&id) || id.is_nil() {
                    return Err("topic has no broker-assigned ID".into());
                }
                self.saved_ids.insert(topic, id);
                format!("saved t{topic}")
            }
            Extra::MetadataById { topic, id } => {
                let api = ApiKey::Metadata;
                if self.version(api, v) < Some(12) {
                    return Err(format!("unavailable: {api:?} by ID version {v}"));
                }
                let id = self.lookup_id(topic, id).await;
                let req = MetadataRequest::default()
                    .with_allow_auto_topic_creation(false)
                    .with_topics(Some(vec![
                        MetadataRequestTopic::default().with_topic_id(id),
                    ]));
                let r = ask!(any, Metadata, req);
                let rows: Vec<_> = r
                    .topics
                    .iter()
                    .map(|t| {
                        let mut partitions: Vec<_> = t
                            .partitions
                            .iter()
                            .map(|p| (p.partition_index, code(p.error_code)))
                            .collect();
                        partitions.sort();
                        (
                            t.name.as_ref().map(|t| self.topic_name(&t.0)),
                            t.topic_id == id,
                            t.topic_id.is_nil(),
                            code(t.error_code),
                            partitions,
                        )
                    })
                    .collect();
                format!("{rows:?}")
            }
            Extra::DeleteTopicById { topic, id } => {
                let api = ApiKey::DeleteTopics;
                if self.version(api, v) < Some(6) {
                    return Err(format!("unavailable: {api:?} by ID version {v}"));
                }
                let id = self.lookup_id(topic, id).await;
                let req = DeleteTopicsRequest::default()
                    .with_timeout_ms(10_000)
                    .with_topics(vec![DeleteTopicState::default().with_topic_id(id)]);
                let r = ask!(any, DeleteTopics, req);
                let rows: Vec<_> = r
                    .responses
                    .iter()
                    .map(|t| {
                        (
                            t.name.as_ref().map(|t| self.topic_name(&t.0)),
                            t.topic_id == id,
                            t.topic_id.is_nil(),
                            code(t.error_code),
                        )
                    })
                    .collect();
                if r.responses
                    .iter()
                    .any(|t| t.topic_id == id && t.error_code == 0)
                {
                    self.wait_deleted(topic).await?;
                }
                format!("{rows:?}")
            }
            Extra::FetchById { part, id } => {
                let api = ApiKey::Fetch;
                if self.version(api, v) < Some(13) {
                    return Err(format!("unavailable: {api:?} by ID version {v}"));
                }
                let broker = self.leader(part).await;
                let id = self.lookup_id(part.0, id).await;
                let req = FetchRequest::default()
                    .with_session_epoch(-1)
                    .with_max_bytes(1 << 20)
                    .with_topics(vec![
                        FetchTopic::default()
                            .with_topic_id(id)
                            .with_partitions(vec![
                                FetchPartition::default()
                                    .with_partition(part.1)
                                    .with_partition_max_bytes(1 << 20),
                            ]),
                    ]);
                let r = ask!(broker, Fetch, req);
                let rows: Vec<_> = r
                    .responses
                    .iter()
                    .flat_map(|t| {
                        t.partitions.iter().map(|p| {
                            (
                                t.topic_id == id,
                                p.partition_index,
                                code(p.error_code),
                                p.high_watermark,
                                p.log_start_offset,
                            )
                        })
                    })
                    .collect();
                format!("{} {rows:?}", code(r.error_code))
            }
            Extra::ProduceById { part, id } => {
                let api = ApiKey::Produce;
                if self.version(api, v) < Some(13) {
                    return Err(format!("unavailable: {api:?} by ID version {v}"));
                }
                let broker = self.leader(part).await;
                let id = self.lookup_id(part.0, id).await;
                let mut bytes = BatchBuilder::default();
                bytes.push(1_700_000_000_000, None, Some(b"by id"));
                let bytes = bytes
                    .finish(KafkaCompression::None, Stamp::NONE)
                    .expect("nothing to compress");
                let req = ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(10_000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_topic_id(id)
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(part.1)
                                    .with_records(Some(bytes)),
                            ]),
                    ]);
                let r = ask!(broker, Produce, req);
                let rows: Vec<_> = r
                    .responses
                    .iter()
                    .flat_map(|t| {
                        t.partition_responses
                            .iter()
                            .map(|p| (t.topic_id == id, p.index, code(p.error_code), p.base_offset))
                    })
                    .collect();
                format!("{rows:?}")
            }
            Extra::FetchSession { part, step } => self.fetch_session(v, part, step).await?,
            Extra::ConsumerHeartbeat { group, leave } => {
                let id = self.group(group);
                let broker = self.coordinator(&id.0, false).await;
                self.leader((0, 0)).await;
                let member = text(Uuid::from_u128(u128::from(group) + 1).to_string());
                let mut req = ConsumerGroupHeartbeatRequest::default()
                    .with_group_id(id)
                    .with_member_id(member.clone());
                if leave {
                    req.member_epoch = -1;
                } else {
                    req.rebalance_timeout_ms = 60_000;
                    req.subscribed_topic_names = Some(vec![self.topic(0)]);
                    req.topic_partitions = Some(vec![]);
                }
                let r = ask!(broker, ConsumerGroupHeartbeat, req);
                let assignment = r.assignment.map(|a| {
                    let mut rows: Vec<_> = a
                        .topic_partitions
                        .into_iter()
                        .map(|mut p| {
                            p.partitions.sort_unstable();
                            (self.returned_topic_id(p.topic_id), p.partitions)
                        })
                        .collect();
                    rows.sort();
                    rows
                });
                let echoed = r.member_id.as_ref().map(|id| id == &member);
                format!(
                    "{} member echoed {echoed:?}, epoch {}, assignment {assignment:?}",
                    code(r.error_code),
                    r.member_epoch
                )
            }
            Extra::ConsumerDescribe { group } => {
                let id = self.group(group);
                let broker = self.coordinator(&id.0, false).await;
                let req = ConsumerGroupDescribeRequest::default().with_group_ids(vec![id]);
                let r = ask!(broker, ConsumerGroupDescribe, req);
                let rows: Vec<_> = r
                    .groups
                    .iter()
                    .map(|g| {
                        (
                            self.topic_name(&g.group_id.0),
                            code(g.error_code),
                            g.group_state.as_str(),
                            g.group_epoch,
                            g.assignment_epoch,
                            g.assignor_name.as_str(),
                            g.members.len(),
                        )
                    })
                    .collect();
                format!("{rows:?}")
            }
        };
        Ok(answer)
    }

    pub(super) async fn wait_deleted(&mut self, topic: u8) -> Result<(), String> {
        let any = self.side.broker.clone();
        for _ in 0..200 {
            let req = MetadataRequest::default()
                .with_allow_auto_topic_creation(false)
                .with_topics(Some(vec![
                    MetadataRequestTopic::default().with_name(Some(self.topic(topic))),
                ]));
            if let Some(ResponseKind::Metadata(r)) = self
                .ask_at(&any, ApiKey::Metadata, LATEST, req.into())
                .await?
                && r.topics
                    .iter()
                    .all(|t| t.error_code == ResponseError::UnknownTopicOrPartition.code())
            {
                self.ids.remove(&topic);
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Err(format!("t{topic} still visible after successful delete"))
    }

    async fn fetch_session(
        &mut self,
        v: Version,
        part: Part,
        step: SessionStep,
    ) -> Result<String, String> {
        let api = ApiKey::Fetch;
        let Some(version) = self.version(api, v).filter(|v| *v >= 7) else {
            return Err(format!("unavailable: {api:?} session version {v}"));
        };
        let broker = self.leader(part).await;
        let topic = if version >= 13 {
            TopicName::default()
        } else {
            self.topic(part.0)
        };
        let id = if version >= 13 {
            self.id(part.0)
        } else {
            Uuid::nil()
        };
        let session = self
            .sessions
            .get(&part)
            .copied()
            .unwrap_or(Session { id: -20, epoch: 1 });
        let mut req = FetchRequest::default()
            .with_max_bytes(1 << 20)
            .with_max_wait_ms(0)
            .with_min_bytes(0);
        match step {
            SessionStep::Open => {
                req.session_epoch = 0;
                req.topics = vec![
                    FetchTopic::default()
                        .with_topic(topic)
                        .with_topic_id(id)
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(part.1)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1 << 20),
                        ]),
                ];
            }
            _ => {
                req.session_id = session.id;
                req.session_epoch = match step {
                    SessionStep::WrongEpoch => session.epoch + 1,
                    SessionStep::Close => -1,
                    _ => session.epoch,
                };
                if step == SessionStep::Forget {
                    req.forgotten_topics_data = vec![
                        ForgottenTopic::default()
                            .with_topic(topic)
                            .with_topic_id(id)
                            .with_partitions(vec![part.1]),
                    ];
                }
            }
        }
        let Some(ResponseKind::Fetch(r)) = self.ask_at(&broker, api, v, req.into()).await? else {
            unreachable!("an answer to something else");
        };
        let handle = match (r.session_id, step) {
            (0, _) => "none",
            (i, SessionStep::Open) if i > 0 => "new",
            (i, _) if i == session.id => "same",
            _ => "unexpected",
        };
        if r.error_code == 0 && r.session_id > 0 {
            let epoch = if step == SessionStep::Open {
                1
            } else {
                session.epoch + 1
            };
            self.sessions.insert(
                part,
                Session {
                    id: r.session_id,
                    epoch,
                },
            );
        }
        // Keep the handle even if the close/forget reply drops it, so the next
        // request checks that the *same* formerly valid ID is no longer usable.
        let mut rows = Vec::new();
        for t in r.responses {
            let name = if version >= 13 {
                self.returned_topic_id(t.topic_id)
            } else {
                self.topic_name(&t.topic.0)
            };
            for p in t.partitions {
                let mut values = Vec::new();
                let mut buf = Vec::new();
                for b in batches(p.records.unwrap_or_default()).map_err(|e| e.to_string())? {
                    for record in b.records(&mut buf).map_err(|e| e.to_string())? {
                        let r = record.map_err(|e| e.to_string())?;
                        values.push((r.offset, r.value.map(|v| v.to_vec())));
                    }
                }
                rows.push((
                    name.clone(),
                    p.partition_index,
                    code(p.error_code),
                    p.high_watermark,
                    p.last_stable_offset,
                    p.log_start_offset,
                    values,
                ));
            }
        }
        rows.sort();
        Ok(format!("{} session {handle} {rows:?}", code(r.error_code)))
    }
}
