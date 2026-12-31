//! What the application wants to read, what it has been assigned, and where it is in each partition.

use std::collections::{BTreeMap, BTreeSet};

use regex::Regex;
use tokio::time::Instant;

use super::{ConsumerError, IsolationLevel, OffsetAndMetadata, OffsetReset, Position};
use crate::assignor::TopicPartition;

type Result<T, E = ConsumerError> = std::result::Result<T, E>;

#[derive(Debug, Clone, Default)]
pub(super) enum Kind {
    #[default]
    None,
    Topics,
    /// Topics are compared with it here.
    Pattern(Regex),
    /// The broker compares.
    RemotePattern(String),
    /// By the application.
    Assigned,
}

#[derive(Debug, Clone, PartialEq)]
enum State {
    /// Nobody has said yet where to begin.
    Initializing,
    /// Waits for an offset of this kind, and does not ask before `retry_at`.
    AwaitReset {
        strategy: OffsetReset,
        retry_at: Option<Instant>,
    },
    /// Everything before this has been given to the application.
    Fetching(Position),
}

#[derive(Debug, Clone)]
struct Partition {
    state: State,
    /// Changes when the position is set by anything else than reading on.
    jumps: u64,
    paused: bool,
    /// The group takes it away, and what has been read is being committed.
    pending_revocation: bool,
    /// The application does not know yet that it has it.
    awaiting_callback: bool,
    high_watermark: Option<i64>,
    last_stable_offset: Option<i64>,
    log_start_offset: Option<i64>,
    end_offset_requested: bool,
}

impl Partition {
    fn new(jumps: u64) -> Self {
        Partition {
            state: State::Initializing,
            jumps,
            paused: false,
            pending_revocation: false,
            awaiting_callback: false,
            high_watermark: None,
            last_stable_offset: None,
            log_start_offset: None,
            end_offset_requested: false,
        }
    }

    fn position(&self) -> Option<Position> {
        match self.state {
            State::Fetching(position) => Some(position),
            _ => None,
        }
    }

    #[cfg(test)]
    fn is_fetchable(&self) -> bool {
        !self.paused
            && !self.pending_revocation
            && !self.awaiting_callback
            && self.position().is_some()
    }
}

/// The position from which a partition should be fetched.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Target {
    pub jumps: u64,
    pub position: Position,
    pub paused: bool,
}

#[derive(Debug, Clone)]
pub(super) struct Subscriptions {
    kind: Kind,
    /// What the application has asked for, or what its pattern matches, or the topics of what it has assigned.
    topics: BTreeSet<String>,
    /// Those of all members, for the one that assigns.
    group_topics: BTreeSet<String>,
    partitions: BTreeMap<TopicPartition, Partition>,
    default_reset: OffsetReset,
    assignment_id: u64,
    jumps: u64,
    changes: u64,
}

impl Subscriptions {
    pub fn new(default_reset: OffsetReset) -> Self {
        Subscriptions {
            kind: Kind::None,
            topics: BTreeSet::new(),
            group_topics: BTreeSet::new(),
            partitions: BTreeMap::new(),
            default_reset,
            assignment_id: 0,
            jumps: 0,
            changes: 0,
        }
    }

    /// Goes up when something else should be fetched, or when other topics matter.
    pub fn changes(&self) -> u64 {
        self.changes
    }

    fn changed(&mut self) {
        self.changes += 1;
    }

    fn become_kind(&mut self, kind: Kind) -> Result<()> {
        use std::mem::discriminant;
        if !matches!(self.kind, Kind::None) && discriminant(&self.kind) != discriminant(&kind) {
            return Err(ConsumerError::State(
                "subscription to topics, partitions and pattern are mutually exclusive".into(),
            ));
        }
        self.kind = kind;
        self.changed();
        Ok(())
    }

    /// Says whether that has changed anything.
    pub fn subscribe(&mut self, topics: BTreeSet<String>) -> Result<bool> {
        self.become_kind(Kind::Topics)?;
        Ok(self.change_topics(topics))
    }

    pub fn subscribe_pattern(&mut self, pattern: Regex) -> Result<()> {
        self.become_kind(Kind::Pattern(pattern))
    }

    pub fn subscribe_remote_pattern(&mut self, pattern: String) -> Result<()> {
        self.become_kind(Kind::RemotePattern(pattern))
    }

    /// The topics that match the pattern now.
    pub fn subscribe_from_pattern(&mut self, topics: BTreeSet<String>) -> bool {
        debug_assert!(matches!(self.kind, Kind::Pattern(_)));
        self.change_topics(topics)
    }

    fn change_topics(&mut self, topics: BTreeSet<String>) -> bool {
        let changed = self.topics != topics;
        self.changed();
        self.topics = topics;
        changed
    }

    /// The topics of the group, for which its leader needs metadata. Says whether there are more than our own.
    pub fn group_subscribe(&mut self, topics: BTreeSet<String>) -> bool {
        self.group_topics = topics;
        self.changed();
        !self.topics.is_superset(&self.group_topics)
    }

    pub fn reset_group_subscription(&mut self) {
        self.group_topics.clear();
        self.changed();
    }

    pub fn assign_from_user(&mut self, partitions: BTreeSet<TopicPartition>) -> Result<bool> {
        self.become_kind(Kind::Assigned)?;
        if self.partitions.keys().eq(&partitions) {
            return Ok(false);
        }
        let topics = partitions.iter().map(|(t, _)| t.clone()).collect();
        self.set_partitions(partitions);
        Ok(self.change_topics(topics))
    }

    /// What the group has given to us. Partitions that we had already keep their positions.
    pub fn assign_from_group(&mut self, partitions: BTreeSet<TopicPartition>) {
        debug_assert!(self.has_group_assignment());
        self.set_partitions(partitions);
    }

    /// The same, but nothing happens with the `added` ones before the application knows about them.
    pub fn assign_awaiting_callback(
        &mut self,
        partitions: BTreeSet<TopicPartition>,
        added: &BTreeSet<TopicPartition>,
    ) {
        self.assign_from_group(partitions);
        self.each(added, |p| p.awaiting_callback = true);
    }

    pub fn enable_awaiting_callback(&mut self, partitions: &BTreeSet<TopicPartition>) {
        self.each(partitions, |p| p.awaiting_callback = false);
        self.changed();
    }

    fn set_partitions(&mut self, partitions: BTreeSet<TopicPartition>) {
        self.assignment_id += 1;
        self.changed();
        self.jumps += 1;
        let jumps = self.jumps;
        let mut old = std::mem::take(&mut self.partitions);
        self.partitions = partitions
            .into_iter()
            .map(|tp| {
                let state = old.remove(&tp).unwrap_or_else(|| Partition::new(jumps));
                (tp, state)
            })
            .collect();
    }

    /// Whether we have asked for all of these.
    pub fn matches_subscription(&self, partitions: &BTreeSet<TopicPartition>) -> bool {
        partitions.iter().all(|(topic, _)| match &self.kind {
            Kind::Pattern(pattern) => pattern.is_match(topic),
            _ => self.topics.contains(topic),
        })
    }

    pub fn unsubscribe(&mut self) {
        self.kind = Kind::None;
        self.topics.clear();
        self.group_topics.clear();
        self.partitions.clear();
        self.assignment_id += 1;
        self.changed();
    }

    pub fn kind(&self) -> &Kind {
        &self.kind
    }

    /// Whether the group decides about the partitions.
    pub fn has_group_assignment(&self) -> bool {
        !matches!(self.kind, Kind::None | Kind::Assigned)
    }

    /// Empty if the application has assigned partitions itself.
    pub fn subscription(&self) -> BTreeSet<String> {
        match self.has_group_assignment() {
            true => self.topics.clone(),
            false => BTreeSet::new(),
        }
    }

    pub fn is_subscription(&self, topics: &BTreeSet<String>) -> bool {
        self.topics == *topics
    }

    /// The topics whose metadata we need.
    pub fn metadata_topics(&self) -> BTreeSet<String> {
        // The group has met without us having joined since: we need what it had and what we have now.
        &self.topics | &self.group_topics
    }

    #[cfg(test)]
    pub fn assignment_id(&self) -> u64 {
        self.assignment_id
    }

    pub fn assigned(&self) -> BTreeSet<TopicPartition> {
        self.partitions.keys().cloned().collect()
    }

    /// Those that the application has heard of.
    pub fn known_assigned(&self) -> BTreeSet<TopicPartition> {
        self.those(|p| !p.awaiting_callback)
    }

    /// Changes when a partition comes to us, or when its position is set. Never 0 for one that we have.
    pub fn jumps(&self, tp: &TopicPartition) -> u64 {
        self.partitions.get(tp).map_or(0, |p| p.jumps)
    }

    pub fn is_assigned(&self, tp: &TopicPartition) -> bool {
        self.partitions.contains_key(tp)
    }

    fn part(&self, tp: &TopicPartition) -> Result<&Partition> {
        self.partitions.get(tp).ok_or_else(|| not_assigned(tp))
    }

    fn part_mut(&mut self, tp: &TopicPartition) -> Result<&mut Partition> {
        self.partitions.get_mut(tp).ok_or_else(|| not_assigned(tp))
    }

    fn each(&mut self, partitions: &BTreeSet<TopicPartition>, f: impl Fn(&mut Partition)) {
        for tp in partitions {
            if let Some(part) = self.partitions.get_mut(tp) {
                f(part);
            }
        }
    }

    fn those(&self, filter: impl Fn(&Partition) -> bool) -> BTreeSet<TopicPartition> {
        let found = self.partitions.iter().filter(|(_, p)| filter(p));
        found.map(|(tp, _)| tp.clone()).collect()
    }

    // Positions.

    pub fn seek(&mut self, tp: &TopicPartition, position: Position) -> Result<()> {
        self.jumps += 1;
        let jumps = self.jumps;
        let part = self.part_mut(tp)?;
        part.state = State::Fetching(position);
        part.jumps = jumps;
        self.changed();
        Ok(())
    }

    /// The result of a reset, if that is still what we are waiting for.
    pub fn seek_after_reset(
        &mut self,
        tp: &TopicPartition,
        position: Position,
        asked: OffsetReset,
    ) {
        let wants = |p: &Partition| matches!(p.state, State::AwaitReset { strategy, .. } if strategy == asked);
        if self.partitions.get(tp).is_some_and(wants) {
            let _ = self.seek(tp, position);
        }
    }

    /// What the group has committed, if nobody has said anything else in the meantime.
    pub fn seek_to_committed(&mut self, tp: &TopicPartition, position: Position) {
        let wants = |p: &Partition| p.state == State::Initializing;
        if self.partitions.get(tp).is_some_and(wants) {
            let _ = self.seek(tp, position);
        }
    }

    /// Everything before `position` has been given to the application.
    pub fn advance(&mut self, tp: &TopicPartition, position: Position) -> Result<()> {
        let part = self.part_mut(tp)?;
        match &mut part.state {
            State::Fetching(old) => *old = position,
            _ => {
                return Err(ConsumerError::State(format!(
                    "no valid position of {}-{} to go on from",
                    tp.0, tp.1
                )));
            }
        }
        Ok(())
    }

    pub fn position(&self, tp: &TopicPartition) -> Result<Option<Position>> {
        Ok(self.part(tp)?.position())
    }

    /// What can be committed: everything that has a position.
    pub fn all_consumed(&self) -> BTreeMap<TopicPartition, OffsetAndMetadata> {
        let consumed = self.partitions.iter().filter_map(|(tp, p)| {
            let position = p.position()?;
            let offset = OffsetAndMetadata {
                offset: position.offset,
                leader_epoch: position.epoch,
                metadata: String::new(),
            };
            Some((tp.clone(), offset))
        });
        consumed.collect()
    }

    pub fn request_reset(&mut self, tp: &TopicPartition, strategy: OffsetReset) -> Result<()> {
        self.part_mut(tp)?.state = State::AwaitReset {
            strategy,
            retry_at: None,
        };
        self.changed();
        Ok(())
    }

    /// With the policy of the configuration. An error if there is none.
    pub fn request_default_reset(&mut self, tp: &TopicPartition) -> Result<()> {
        if self.default_reset == OffsetReset::None {
            return Err(ConsumerError::NoOffset(vec![tp.clone()]));
        }
        self.request_reset(tp, self.default_reset)
    }

    pub fn has_default_reset(&self) -> bool {
        self.default_reset != OffsetReset::None
    }

    #[cfg(test)]
    pub fn is_reset_needed(&self, tp: &TopicPartition) -> Result<bool> {
        Ok(matches!(self.part(tp)?.state, State::AwaitReset { .. }))
    }

    /// Those for which an offset has to be looked up now, and which one.
    pub fn needing_reset(&self, now: Instant) -> Vec<(TopicPartition, OffsetReset)> {
        let needing = self.partitions.iter().filter_map(|(tp, p)| match p.state {
            State::AwaitReset { strategy, retry_at } if retry_at.is_none_or(|at| at <= now) => {
                Some((tp.clone(), strategy))
            }
            _ => None,
        });
        needing.collect()
    }

    /// Nobody asks for these resets before `at`.
    pub fn retry_reset_at(&mut self, partitions: &BTreeSet<TopicPartition>, at: Instant) {
        self.each(partitions, |p| {
            if let State::AwaitReset { retry_at, .. } = &mut p.state {
                *retry_at = Some(at);
            }
        });
    }

    pub fn next_retry(&self) -> Option<Instant> {
        let waiting = self.partitions.values().filter_map(|p| match p.state {
            State::AwaitReset { retry_at, .. } => retry_at,
            _ => None,
        });
        waiting.min()
    }

    pub fn has_all_positions(&self) -> bool {
        self.partitions.values().all(|p| p.position().is_some())
    }

    /// Those that need an offset from the group. Not those that the application does not know about yet: it may choose
    /// a position itself.
    pub fn initializing(&self) -> BTreeSet<TopicPartition> {
        self.those(|p| p.state == State::Initializing && !p.awaiting_callback)
    }

    /// The group has committed nothing for these.
    pub fn reset_initializing(&mut self, partitions: &BTreeSet<TopicPartition>) -> Result<()> {
        let missing: Vec<TopicPartition> = self
            .initializing()
            .into_iter()
            .filter(|tp| partitions.contains(tp))
            .collect();
        if self.default_reset == OffsetReset::None {
            return match missing.is_empty() {
                true => Ok(()),
                false => Err(ConsumerError::NoOffset(missing)),
            };
        }
        for tp in missing {
            self.request_reset(&tp, self.default_reset)?;
        }
        Ok(())
    }

    // Whether it can be fetched.

    #[cfg(test)]
    pub fn is_fetchable(&self, tp: &TopicPartition) -> bool {
        self.partitions
            .get(tp)
            .is_some_and(|p| self.is_subscribed(tp) && p.is_fetchable())
    }

    /// After a change of the subscription, we still have partitions of topics that nobody wants any more.
    fn is_subscribed(&self, tp: &TopicPartition) -> bool {
        !matches!(self.kind, Kind::Topics) || self.topics.contains(&tp.0)
    }

    /// What should be fetched, and from where. Paused partitions are in it, because what has been fetched for them stays.
    pub fn targets(&self) -> impl Iterator<Item = (&TopicPartition, Target)> {
        self.partitions.iter().filter_map(|(tp, p)| {
            let position = p.position()?;
            if p.awaiting_callback || !self.is_subscribed(tp) {
                return None;
            }
            let target = Target {
                jumps: p.jumps,
                position,
                paused: p.paused || p.pending_revocation,
            };
            Some((tp, target))
        })
    }

    pub fn pause(&mut self, tp: &TopicPartition) -> Result<()> {
        self.part_mut(tp)?.paused = true;
        self.changed();
        Ok(())
    }

    pub fn resume(&mut self, tp: &TopicPartition) -> Result<()> {
        self.part_mut(tp)?.paused = false;
        self.changed();
        Ok(())
    }

    #[cfg(test)]
    pub fn is_paused(&self, tp: &TopicPartition) -> bool {
        self.partitions.get(tp).is_some_and(|p| p.paused)
    }

    pub fn paused(&self) -> BTreeSet<TopicPartition> {
        self.those(|p| p.paused)
    }

    pub fn mark_pending_revocation(&mut self, partitions: &BTreeSet<TopicPartition>) {
        self.each(partitions, |p| p.pending_revocation = true);
        self.changed();
    }

    // The ends of partitions.

    /// Those that are known. Says whether it is assigned.
    pub fn update_ends(
        &mut self,
        tp: &TopicPartition,
        high_watermark: Option<i64>,
        last_stable: Option<i64>,
        log_start: Option<i64>,
    ) -> bool {
        let Some(p) = self.partitions.get_mut(tp) else {
            return false;
        };
        if high_watermark.is_some() || last_stable.is_some() {
            p.end_offset_requested = false;
        }
        p.high_watermark = high_watermark.or(p.high_watermark);
        p.last_stable_offset = last_stable.or(p.last_stable_offset);
        p.log_start_offset = log_start.or(p.log_start_offset);
        true
    }

    pub fn end_offset(&self, tp: &TopicPartition, level: IsolationLevel) -> Result<Option<i64>> {
        let part = self.part(tp)?;
        Ok(match level {
            IsolationLevel::ReadCommitted => part.last_stable_offset,
            IsolationLevel::ReadUncommitted => part.high_watermark,
        })
    }

    /// How many offsets are between the position and the end.
    pub fn lag(&self, tp: &TopicPartition, level: IsolationLevel) -> Result<Option<i64>> {
        let end = self.end_offset(tp, level)?;
        let position = self.position(tp)?;
        Ok(end.zip(position).map(|(end, p)| end - p.offset))
    }

    #[cfg(test)]
    pub fn lead(&self, tp: &TopicPartition) -> Result<Option<i64>> {
        let part = self.part(tp)?;
        let start = part.log_start_offset;
        Ok(start
            .zip(part.position())
            .map(|(start, p)| p.offset - start))
    }

    /// `true` for the first one who asks, until the end is known.
    pub fn request_end_offset(&mut self, tp: &TopicPartition) -> Result<bool> {
        let part = self.part_mut(tp)?;
        Ok(!std::mem::replace(&mut part.end_offset_requested, true))
    }
}

fn not_assigned((topic, partition): &TopicPartition) -> ConsumerError {
    ConsumerError::State(format!(
        "no current assignment for partition {topic}-{partition}"
    ))
}
