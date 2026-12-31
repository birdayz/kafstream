//! Fetch sessions (KIP-227): a broker remembers what a reader waits for, and is only told what changes.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use kafka_protocol::error::ResponseError;
use uuid::Uuid;

use super::Key;

/// The epoch of a request that asks for a new session.
const INITIAL: i32 = 0;
/// The epoch of a request that wants no session, and closes the one that it names.
const FINAL: i32 = -1;

/// What a request says about a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Asked {
    /// Nil if it is not known.
    pub topic_id: Uuid,
    pub offset: i64,
    pub leader_epoch: Option<i32>,
    pub max_bytes: i32,
}

/// The part of a request that depends on the session.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Delta {
    pub session_id: i32,
    pub epoch: i32,
    pub send: Vec<(Key, Asked)>,
    /// No longer wanted, with the ID of the topic.
    pub forget: Vec<(Key, Uuid)>,
    /// Topics that were deleted and created again: the old ID. Only for versions that have IDs.
    pub replaced: Vec<(Key, Uuid)>,
    /// Whether each topic has an ID, so that a request can have IDs instead of names.
    pub has_ids: bool,
}

/// Why an answer cannot be used. The next request begins a new session.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refused {
    /// The broker does not know this session (any more), or something of it. It is asked again right away.
    Session(ResponseError),
    /// Another error for all partitions.
    Error(ResponseError),
    /// The broker wants us to slow down, and has not looked at anything.
    Throttled,
    /// Partitions are missing, or nobody has asked for them.
    Partitions(String),
}

#[derive(Default)]
pub(super) struct Session {
    id: i32,
    /// Of the next request.
    epoch: i32,
    asked: BTreeMap<Key, Asked>,
    /// What the broker has not been told yet.
    changed: BTreeSet<Key>,
    forget: BTreeMap<Key, Uuid>,
    replaced: BTreeMap<Key, Uuid>,
    names: HashMap<Uuid, (Arc<str>, usize)>,
    without_id: usize,
}

impl Session {
    pub fn id(&self) -> i32 {
        self.id
    }

    pub fn get(&self, key: &Key) -> Option<&Asked> {
        self.asked.get(key)
    }

    pub fn keys(&self) -> impl Iterator<Item = &Key> {
        self.asked.keys()
    }

    /// The topic with that ID, if a partition of it is in the session.
    pub fn topic(&self, id: &Uuid) -> Option<&Arc<str>> {
        self.names.get(id).map(|(name, _)| name)
    }

    fn is_full(&self) -> bool {
        matches!(self.epoch, INITIAL | FINAL)
    }

    /// From the next request on, the broker looks for this.
    pub fn set(&mut self, key: Key, asked: Asked) {
        let old = self.asked.insert(key.clone(), asked);
        if old == Some(asked) {
            return;
        }
        match old {
            Some(old) => {
                self.count_out(&old);
                let both = !old.topic_id.is_nil() && !asked.topic_id.is_nil();
                if both && old.topic_id != asked.topic_id && !self.replaced.contains_key(&key) {
                    self.replaced.insert(key.clone(), old.topic_id);
                }
            }
            // It was taken out since the last request, so the broker still has it.
            None => match self.forget.remove(&key) {
                Some(id) if id != asked.topic_id && !id.is_nil() && !asked.topic_id.is_nil() => {
                    self.replaced.insert(key.clone(), id);
                }
                _ => {}
            },
        }
        if asked.topic_id.is_nil() {
            self.without_id += 1;
        } else {
            let name = || (key.0.clone(), 0);
            self.names.entry(asked.topic_id).or_insert_with(name).1 += 1;
        }
        self.changed.insert(key);
    }

    pub fn remove(&mut self, key: &Key) {
        let Some(old) = self.asked.remove(key) else {
            return;
        };
        self.count_out(&old);
        self.changed.remove(key);
        // If the topic was replaced since the last request, the broker only knows the old one.
        let id = self.replaced.remove(key).unwrap_or(old.topic_id);
        // It may not know it at all, which does no harm.
        self.forget.insert(key.clone(), id);
    }

    fn count_out(&mut self, old: &Asked) {
        if old.topic_id.is_nil() {
            self.without_id -= 1;
        } else if let Some((_, n)) = self.names.get_mut(&old.topic_id) {
            *n -= 1;
            if *n == 0 {
                self.names.remove(&old.topic_id);
            }
        }
    }

    /// The next request. It has to be answered before the one after it.
    pub fn request(&mut self) -> Delta {
        let changed = std::mem::take(&mut self.changed);
        let mut forget = std::mem::take(&mut self.forget);
        let mut replaced = std::mem::take(&mut self.replaced);
        let send = if self.is_full() {
            forget.clear();
            replaced.clear();
            self.asked.iter().map(|(k, a)| (k.clone(), *a)).collect()
        } else {
            let asked = &self.asked;
            let send = changed.into_iter().filter_map(|k| {
                let asked = *asked.get(&k)?;
                Some((k, asked))
            });
            send.collect()
        };
        Delta {
            session_id: self.id,
            epoch: self.epoch,
            send,
            has_ids: self.without_id == 0 && forget.values().all(|id| !id.is_nil()),
            forget: forget.into_iter().collect(),
            replaced: replaced.into_iter().collect(),
        }
    }

    /// `got` has the partitions of the answer, and `strange` what cannot belong to any of them.
    pub fn answer(
        &mut self,
        error: i16,
        session_id: i32,
        throttled: bool,
        got: &BTreeSet<&Key>,
        strange: Option<String>,
    ) -> Result<(), Refused> {
        use ResponseError as E;
        if let Some(error) = ResponseError::try_from_code(error) {
            if error == E::FetchSessionIdNotFound {
                self.id = 0;
            }
            self.epoch = INITIAL;
            return Err(match error {
                E::FetchSessionIdNotFound
                | E::InvalidFetchSessionEpoch
                | E::FetchSessionTopicIdError => Refused::Session(error),
                error => Refused::Error(error),
            });
        }
        let full = self.is_full();
        if full && got.is_empty() && throttled {
            (self.id, self.epoch) = (0, INITIAL);
            return Err(Refused::Throttled);
        }
        let extra = got.iter().find(|k| !self.asked.contains_key(**k));
        let problem = strange
            .or_else(|| extra.map(|(t, p)| format!("nobody has asked for {t}/{p}")))
            .or_else(|| {
                // All of them are known, so it is enough to count.
                let missing = self.asked.len() - got.len();
                (full && missing > 0).then(|| format!("{missing} partitions are missing"))
            });
        if let Some(problem) = problem {
            if full {
                self.id = 0;
            }
            self.epoch = INITIAL;
            return Err(Refused::Partitions(problem));
        }
        (self.id, self.epoch) = match (session_id, full) {
            (0, _) => (0, INITIAL),
            (id, true) => (id, 1),
            (_, false) => (self.id, self.epoch.checked_add(1).unwrap_or(1)),
        };
        Ok(())
    }

    /// No answer came. If there is a session, the next request closes it and begins a new one.
    pub fn failed(&mut self) {
        self.epoch = INITIAL;
    }
}
