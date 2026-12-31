//! Witness an expected generation rejection at the broker, not just in the client's reply.

use std::collections::BTreeMap;
use std::sync::Mutex;

use kafka_client::send::GroupMetadata;
use kafka_client::{Error, TopicPartition};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{SyncGroupRequest, TxnOffsetCommitRequest};

use crate::history::Outcome;
use crate::kafka::{Moved, Watcher};

#[derive(Default)]
pub(in crate::run) struct OffsetAttempts(Mutex<Observations>);

#[derive(Default)]
struct Observations {
    assigned: BTreeMap<Membership, E>,
    pending: BTreeMap<String, Pending>,
}

type Membership = (String, String, Option<String>, i32);

struct Pending {
    group: GroupMetadata,
    offsets: BTreeMap<TopicPartition, i64>,
    rejection: Option<E>,
    advanced_to: Option<i32>,
    unverified: bool,
}

impl Pending {
    fn matches(&self, req: &TxnOffsetCommitRequest) -> bool {
        if req.group_id.0.as_str() != self.group.group_id
            || req.member_id.as_str() != self.group.member_id
            || req.group_instance_id.as_deref() != self.group.group_instance_id.as_deref()
            || req.generation_id_or_member_epoch != self.group.generation_id
        {
            return false;
        }
        let mut actual = BTreeMap::new();
        for t in &req.topics {
            for p in &t.partitions {
                let offset = (
                    p.committed_offset,
                    p.committed_leader_epoch,
                    p.committed_metadata.as_deref(),
                );
                if actual
                    .insert((t.name.0.as_str(), p.partition_index), offset)
                    .is_some()
                {
                    return false;
                }
            }
        }
        actual.len() == self.offsets.len()
            && self.offsets.iter().all(|((topic, partition), offset)| {
                actual.get(&(topic.as_str(), *partition)) == Some(&(*offset, -1, Some("")))
            })
    }
}

pub(super) struct Attempt<'a> {
    attempts: &'a OffsetAttempts,
    id: String,
}

impl OffsetAttempts {
    pub(super) fn expect(
        &self,
        id: String,
        group: &GroupMetadata,
        offsets: &BTreeMap<TopicPartition, i64>,
    ) -> Attempt<'_> {
        let mut observations = self.0.lock().unwrap();
        let rejection = observations
            .assigned
            .get(&(
                group.group_id.clone(),
                group.member_id.clone(),
                group.group_instance_id.clone(),
                group.generation_id,
            ))
            .copied();
        let pending = Pending {
            group: group.clone(),
            rejection,
            offsets: offsets.clone(),
            advanced_to: None,
            unverified: false,
        };
        let old = observations.pending.insert(id.clone(), pending);
        assert!(old.is_none(), "one transaction at a time for {id}");
        Attempt { attempts: self, id }
    }
}

impl Watcher for OffsetAttempts {
    fn commits(&self, _producer: (i64, i16), _group: &str, _moved: &[Moved<'_>]) -> Vec<String> {
        Vec::new()
    }

    fn classic_assignment(&self, req: &SyncGroupRequest) {
        self.0.lock().unwrap().assigned.insert(
            (
                req.group_id.0.to_string(),
                req.member_id.to_string(),
                req.group_instance_id.as_deref().map(str::to_owned),
                req.generation_id,
            ),
            E::IllegalGeneration,
        );
    }

    fn consumer_assignment(&self, group: &str, member: &str, instance: Option<&str>, epoch: i32) {
        self.0.lock().unwrap().assigned.insert(
            (
                group.into(),
                member.into(),
                instance.map(str::to_owned),
                epoch,
            ),
            E::StaleMemberEpoch,
        );
    }

    fn stale_transaction_offsets(&self, req: &TxnOffsetCommitRequest, current: i32) {
        if let Some(pending) = self
            .0
            .lock()
            .unwrap()
            .pending
            .get_mut(req.transactional_id.0.as_str())
        {
            if pending.rejection.is_some()
                && current > pending.group.generation_id
                && pending.matches(req)
            {
                pending.advanced_to = Some(current);
            } else {
                pending.unverified = true;
            }
        }
    }
}

impl Attempt<'_> {
    pub(super) fn outcome(self, error: &Error) -> Outcome {
        if matches!(
            error,
            Error::Broker {
                context: "TxnOffsetCommit",
                error: E::IllegalGeneration | E::StaleMemberEpoch,
                ..
            }
        ) {
            let attempts = self.attempts.0.lock().unwrap();
            let pending = &attempts.pending[&self.id];
            if pending.rejection == error.code()
                && let Some(current) = pending.advanced_to.filter(|_| !pending.unverified)
            {
                let requested = pending.group.generation_id;
                return Outcome::Later(format!(
                    "{error} (generation {requested}, coordinator now at {current})"
                ));
            }
        }
        Outcome::Err(error.to_string())
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        self.attempts.0.lock().unwrap().pending.remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use kafka_protocol::messages::{
        GroupId, TopicName, TransactionalId,
        txn_offset_commit_request::{TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic},
    };
    use kafka_protocol::protocol::StrBytes;

    use super::*;

    #[test]
    fn an_unwitnessed_or_wrong_offset_rejection_is_an_error() {
        let attempts = OffsetAttempts::default();
        let text = StrBytes::from_static_str;
        let id = "tx";
        let group = GroupMetadata {
            group_id: "group".into(),
            member_id: "member".into(),
            generation_id: 7,
            group_instance_id: Some("instance".into()),
        };
        let offsets = BTreeMap::from([(("t0".to_owned(), 0), 42)]);
        let request = TxnOffsetCommitRequest::default()
            .with_transactional_id(TransactionalId(text(id)))
            .with_group_id(GroupId(text("group")))
            .with_member_id(text("member"))
            .with_generation_id_or_member_epoch(7)
            .with_group_instance_id(Some(text("instance")))
            .with_topics(vec![
                TxnOffsetCommitRequestTopic::default()
                    .with_name(TopicName(text("t0")))
                    .with_partitions(vec![
                        TxnOffsetCommitRequestPartition::default()
                            .with_committed_offset(42)
                            .with_committed_metadata(Some(text(""))),
                    ]),
            ]);
        let error = Error::broker("TxnOffsetCommit", E::IllegalGeneration);
        let pending = attempts.expect(id.into(), &group, &offsets);
        assert_eq!(pending.outcome(&error), Outcome::Err(error.to_string()));

        let pending = attempts.expect(id.into(), &group, &offsets);
        attempts.stale_transaction_offsets(&request, 8);
        assert_eq!(pending.outcome(&error), Outcome::Err(error.to_string()));

        attempts.classic_assignment(
            &SyncGroupRequest::default()
                .with_group_id(GroupId(text("group")))
                .with_member_id(text("member"))
                .with_group_instance_id(Some(text("instance")))
                .with_generation_id(7),
        );
        let mut wrong_offset = request.clone();
        wrong_offset.topics[0].partitions[0].committed_offset += 1;
        for wrong in [
            request.clone().with_generation_id_or_member_epoch(6),
            request.clone().with_member_id(text("other-member")),
            wrong_offset,
        ] {
            let pending = attempts.expect(id.into(), &group, &offsets);
            attempts.stale_transaction_offsets(&wrong, 8);
            assert_eq!(pending.outcome(&error), Outcome::Err(error.to_string()));
        }
        let pending = attempts.expect(id.into(), &group, &offsets);
        attempts.stale_transaction_offsets(&request, 7);
        assert_eq!(pending.outcome(&error), Outcome::Err(error.to_string()));

        let pending = attempts.expect(id.into(), &group, &offsets);
        attempts.stale_transaction_offsets(&request, 8);
        let stale = Error::broker("TxnOffsetCommit", E::StaleMemberEpoch);
        assert_eq!(pending.outcome(&stale), Outcome::Err(stale.to_string()));
        let pending = attempts.expect(id.into(), &group, &offsets);
        attempts.stale_transaction_offsets(&request, 8);
        assert!(matches!(pending.outcome(&error), Outcome::Later(_)));

        let attempts = OffsetAttempts::default();
        attempts.consumer_assignment("group", "member", Some("instance"), 7);
        let pending = attempts.expect(id.into(), &group, &offsets);
        attempts.stale_transaction_offsets(&request, 7);
        assert_eq!(pending.outcome(&stale), Outcome::Err(stale.to_string()));
        let pending = attempts.expect(id.into(), &group, &offsets);
        attempts.stale_transaction_offsets(&request, 8);
        assert!(matches!(pending.outcome(&stale), Outcome::Later(_)));
    }
}
