//! What the application calls, as far as it is decided at once.

use std::collections::{BTreeMap, BTreeSet};

use regex::Regex;
use tokio::time::Instant;

use super::core::{Core, Generation, Order, Purpose};
use super::subscription::{Kind, Subscriptions};
use super::{ConsumerError, Event, GroupMetadata, GroupProtocol, IsolationLevel, LeaveGroup};
use crate::assignor::TopicPartition;
use crate::{Error, Result};

impl Core {
    /// The application has got something, or has stopped waiting.
    pub fn end_poll(&mut self, now: Instant) {
        self.in_poll = false;
        self.classic.heartbeat.poll(now);
        self.modern.poll_until = now + self.config.max_poll_interval;
    }

    pub fn check_can_subscribe(&self) -> Result<()> {
        self.group_id()?;
        if !self.is_modern() && self.classic.protocol.is_none() {
            let text = "partition.assignment.strategy must have at least one assignor";
            return Err(Error::Config(text.into()));
        }
        Ok(())
    }

    pub fn subscribe(&mut self, topics: BTreeSet<String>) -> Result<()> {
        self.subscriptions.subscribe(topics)?;
        self.modern.subscription_updated = true;
        Ok(())
    }

    pub fn subscribe_pattern(&mut self, pattern: &str) -> Result<()> {
        let wrong = |e: &dyn std::fmt::Display| {
            ConsumerError::State(format!("the pattern {pattern:?} is wrong: {e}"))
        };
        if pattern.is_empty() {
            return Err(wrong(&"it is empty").into());
        }
        match self.config.group_protocol {
            GroupProtocol::Classic => {
                // The whole name has to match, as in Java and as in a broker.
                let whole = Regex::new(&format!("^(?:{pattern})$")).map_err(|e| wrong(&e))?;
                self.subscriptions.subscribe_pattern(whole)?;
                self.match_pattern();
            }
            GroupProtocol::Consumer => {
                self.subscriptions
                    .subscribe_remote_pattern(pattern.into())?;
                self.modern.subscription_updated = true;
            }
        }
        Ok(())
    }

    pub fn unsubscribe(&mut self, now: Instant) -> Option<Event> {
        let event = self.drop_partitions();
        self.leave(
            LeaveGroup::Default,
            "the consumer unsubscribed from all topics",
        );
        self.subscriptions.unsubscribe();
        self.failures.clear();
        self.advance(now);
        event
    }

    pub fn assign_by_hand(
        &mut self,
        partitions: BTreeSet<TopicPartition>,
        now: Instant,
    ) -> Result<()> {
        if let Kind::Assigned = self.subscriptions.kind() {
            // Nobody would commit what goes away now.
            self.auto_commit(now);
        }
        self.subscriptions.assign_from_user(partitions)?;
        Ok(())
    }

    pub fn each(
        &mut self,
        partitions: &[TopicPartition],
        f: impl Fn(&mut Subscriptions, &TopicPartition) -> Result<(), ConsumerError>,
    ) -> Result<()> {
        for tp in partitions {
            f(&mut self.subscriptions, tp)?;
        }
        Ok(())
    }

    pub fn lag(&mut self, tp: &TopicPartition) -> Result<Option<i64>> {
        let level = self.config.isolation_level;
        let lag = self.subscriptions.lag(tp, level)?;
        if self.subscriptions.end_offset(tp, level)?.is_none()
            && self.subscriptions.request_end_offset(tp)?
        {
            self.send(Order::EndOffset(tp.clone()), Purpose::Ends);
        }
        Ok(lag)
    }

    /// Where these partitions end for us.
    pub fn on_ends(&mut self, ends: &BTreeMap<TopicPartition, i64>) {
        for (tp, end) in ends {
            let (high, stable) = match self.config.isolation_level {
                IsolationLevel::ReadUncommitted => (Some(*end), None),
                IsolationLevel::ReadCommitted => (None, Some(*end)),
            };
            self.subscriptions.update_ends(tp, high, stable, None);
        }
    }

    pub fn group_metadata(&self) -> Result<GroupMetadata> {
        let generation = match self.is_modern() {
            true => self.modern.generation(),
            false => self.classic.known_generation.clone(),
        };
        let Generation { id, member, .. } = generation;
        Ok(GroupMetadata {
            group_id: self.group_id()?.0.to_string(),
            generation: id,
            member_id: member,
            group_instance_id: self.config.group_instance_id.clone(),
        })
    }

    pub fn enforce_rebalance(&mut self, reason: Option<&str>) -> Result<()> {
        self.group_id()?;
        if self.is_modern() {
            tracing::warn!("a rebalance by hand is not possible with group.protocol=consumer");
            return Ok(());
        }
        let reason = reason.filter(|r| !r.is_empty());
        let reason = reason.unwrap_or("rebalance enforced by user");
        self.classic.request_rejoin(reason);
        Ok(())
    }
}
