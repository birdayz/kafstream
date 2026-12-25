//! Typed state, held in memory and written to the task's database at each checkpoint.

use std::any::Any;
use std::hash::BuildHasher;

use bytes::Bytes;
use hashbrown::HashTable;
use smallvec::SmallVec;

use crate::state::Changes;
use crate::{Result, Value};

/// Position of a key in a [`Cache`]. Valid until the end of the current chunk of records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot(u32);

struct Entry<V> {
    /// Short keys are stored inline, which saves a cache miss per lookup.
    key: SmallVec<[u8; 16]>,
    value: Option<V>,
    /// Checkpoint that contains the last change.
    epoch: u64,
    /// Changed since the last checkpoint, and listed in `dirty`.
    dirty: bool,
    /// Changed since the changes were last applied, and listed in `unapplied`.
    unapplied: bool,
    /// Used since the eviction last came by.
    used: bool,
    free: bool,
}

/// A key-value store. `None` stands for a key that does not exist.
///
/// Reading from object storage is asynchronous and processing is not. So a processor first says which
/// keys it needs with [`want`](Self::want), and finds them loaded when it processes the records.
pub struct Cache<V> {
    hasher: foldhash::fast::RandomState,
    index: HashTable<u32>,
    entries: Vec<Entry<V>>,
    free: Vec<u32>,
    wanted: Vec<u32>,
    dirty: Vec<u32>,
    unapplied: Vec<u32>,
    /// Entries to keep in memory.
    capacity: usize,
    hand: usize,
}

impl<V: Value> Default for Cache<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: Value> Cache<V> {
    pub fn new() -> Self {
        Cache {
            hasher: Default::default(),
            index: HashTable::new(),
            entries: Vec::new(),
            free: Vec::new(),
            wanted: Vec::new(),
            dirty: Vec::new(),
            unapplied: Vec::new(),
            capacity: usize::MAX,
            hand: 0,
        }
    }

    /// Makes sure that the key is loaded before processing starts.
    #[inline]
    pub fn want(&mut self, key: &[u8]) -> Slot {
        let hash = self.hasher.hash_one(key);
        let entries = &mut self.entries;
        if let Some(&i) = self.index.find(hash, |i| *entries[*i as usize].key == *key) {
            entries[i as usize].used = true;
            return Slot(i);
        }
        let entry = Entry {
            key: SmallVec::from_slice(key),
            value: None,
            epoch: 0,
            dirty: false,
            unapplied: false,
            used: true,
            free: false,
        };
        let i = match self.free.pop() {
            Some(i) => {
                self.entries[i as usize] = entry;
                i
            }
            None => {
                self.entries.push(entry);
                u32::try_from(self.entries.len() - 1).expect("less than 4 billion entries per task")
            }
        };
        let (entries, hasher) = (&self.entries, &self.hasher);
        self.index
            .insert_unique(hash, i, |i| hasher.hash_one(&*entries[*i as usize].key));
        self.wanted.push(i);
        Slot(i)
    }

    /// Sets a value without looking at the old one, so the key does not have to be loaded.
    pub fn put(&mut self, key: &[u8], value: Option<V>) {
        let wanted = self.wanted.len();
        let slot = self.want(key);
        self.wanted.truncate(wanted);
        *self.get_mut(slot) = value;
    }

    /// Looks up a key without loading it.
    pub(crate) fn find(&self, key: &[u8]) -> Option<&V> {
        let hash = self.hasher.hash_one(key);
        let found = (self.index).find(hash, |i| *self.entries[*i as usize].key == *key)?;
        self.entries[*found as usize].value.as_ref()
    }

    #[inline]
    pub fn get(&self, slot: Slot) -> Option<&V> {
        self.entries[slot.0 as usize].value.as_ref()
    }

    /// Access for changing the value. Setting it to `None` deletes the key.
    #[inline]
    pub fn get_mut(&mut self, slot: Slot) -> &mut Option<V> {
        let e = &mut self.entries[slot.0 as usize];
        if !e.dirty {
            e.dirty = true;
            self.dirty.push(slot.0);
        }
        &mut e.value
    }

    /// Takes the value out, to put it back with `restore`.
    #[inline]
    pub(crate) fn take(&mut self, slot: Slot) -> Option<V> {
        self.entries[slot.0 as usize].value.take()
    }

    #[inline]
    pub(crate) fn restore(&mut self, slot: Slot, value: Option<V>, changed: bool) {
        if changed {
            *self.get_mut(slot) = value;
        } else {
            self.entries[slot.0 as usize].value = value;
        }
    }

    /// Everything that changed since the last checkpoint.
    pub fn changed(&self) -> impl Iterator<Item = (&[u8], Option<&V>)> {
        self.dirty.iter().map(|i| {
            let e = &self.entries[*i as usize];
            (&*e.key, e.value.as_ref())
        })
    }
}

/// What the runtime needs from a store, whatever its value type is.
pub trait StateStore: Any + Send {
    /// Makes sure that the key is loaded before processing starts.
    fn want(&mut self, key: &[u8]) -> Slot;
    fn set_capacity(&mut self, entries: usize);
    /// Keys that have to be loaded, and forgets them.
    fn take_wanted(&mut self) -> Vec<(Slot, Bytes)>;
    fn loaded(&mut self, slot: Slot, value: Option<&[u8]>) -> Result<()>;
    /// Adds an entry from the database before processing starts. Returns false if there is no room.
    fn preload(&mut self, key: &[u8], value: &[u8]) -> Result<bool>;
    /// Adds everything that changed since the last checkpoint.
    fn collect_changes(&mut self, epoch: u64, store: u8, changes: &mut Changes);
    /// Adds everything that changed since the last call of this method. Only right after
    /// `collect_changes`, so that nothing is in there that is not part of a checkpoint.
    fn collect_unapplied(&mut self, store: u8, changes: &mut Changes);
    /// Drops entries above the capacity, except those that changed after the checkpoint `applied`:
    /// the database does not have them yet. Returns whether it dropped anything.
    fn evict(&mut self, applied: u64) -> bool;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<V: Value> StateStore for Cache<V> {
    #[inline]
    fn want(&mut self, key: &[u8]) -> Slot {
        Cache::want(self, key)
    }

    fn set_capacity(&mut self, entries: usize) {
        self.capacity = entries;
    }

    fn take_wanted(&mut self) -> Vec<(Slot, Bytes)> {
        let wanted = std::mem::take(&mut self.wanted);
        let key = |i: u32| Bytes::copy_from_slice(&self.entries[i as usize].key);
        wanted.into_iter().map(|i| (Slot(i), key(i))).collect()
    }

    fn loaded(&mut self, slot: Slot, value: Option<&[u8]>) -> Result<()> {
        self.entries[slot.0 as usize].value = value.map(V::read).transpose()?;
        Ok(())
    }

    fn preload(&mut self, key: &[u8], value: &[u8]) -> Result<bool> {
        if self.len() >= self.capacity {
            return Ok(false);
        }
        let slot = self.want(key);
        self.wanted.clear();
        self.loaded(slot, Some(value))?;
        Ok(true)
    }

    fn collect_changes(&mut self, epoch: u64, store: u8, changes: &mut Changes) {
        for i in self.dirty.drain(..) {
            let e = &mut self.entries[i as usize];
            e.dirty = false;
            e.epoch = epoch;
            if !e.unapplied {
                e.unapplied = true;
                self.unapplied.push(i);
            }
            changes.push(store, &e.key, e.value.as_ref());
        }
    }

    fn collect_unapplied(&mut self, store: u8, changes: &mut Changes) {
        debug_assert!(self.dirty.is_empty());
        for i in self.unapplied.drain(..) {
            let e = &mut self.entries[i as usize];
            e.unapplied = false;
            changes.push(store, &e.key, e.value.as_ref());
        }
    }

    fn evict(&mut self, applied: u64) -> bool {
        // Nobody holds a slot between two chunks, but keys that wait to be loaded would get lost.
        if !self.wanted.is_empty() {
            return false;
        }
        let before = self.len();
        // Two rounds: the first one may only clear the `used` marks.
        for _ in 0..2 * self.entries.len() {
            if self.len() <= self.capacity {
                break;
            }
            self.hand = (self.hand + 1) % self.entries.len();
            let e = &mut self.entries[self.hand];
            if e.free || e.dirty || e.unapplied || e.epoch > applied || std::mem::take(&mut e.used)
            {
                continue;
            }
            let hash = self.hasher.hash_one(&*e.key);
            let i = self.hand as u32;
            if let Ok(found) = self.index.find_entry(hash, |j| *j == i) {
                found.remove();
            }
            (e.free, e.value, e.key) = (true, None, SmallVec::new());
            self.free.push(i);
        }
        self.len() < before
    }

    fn len(&self) -> usize {
        self.entries.len() - self.free.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn changed(s: &mut Cache<u64>, epoch: u64) -> usize {
        let mut c = Changes::default();
        s.collect_changes(epoch, 1, &mut c);
        c.len()
    }

    fn unapplied(s: &mut Cache<u64>) -> usize {
        let mut c = Changes::default();
        s.collect_unapplied(1, &mut c);
        c.len()
    }

    fn set(s: &mut Cache<u64>, key: u8, value: u64) {
        let slot = s.want(&[key]);
        s.take_wanted();
        *s.get_mut(slot) = Some(value);
    }

    #[test]
    fn loads_each_key_once_and_tracks_changes() {
        let mut s = Cache::<u64>::new();
        let long = [7; 40];
        let a = s.want(b"a");
        let b = s.want(&long);
        assert_eq!(s.want(b"a"), a);
        assert_eq!(s.want(&long), b);
        assert_eq!(s.take_wanted().len(), 2);
        s.loaded(a, Some(&7u64.to_be_bytes())).unwrap();
        s.loaded(b, None).unwrap();
        assert_eq!((s.get(a), s.get(b)), (Some(&7), None));
        *s.get_mut(a) = Some(8);
        *s.get_mut(a) = Some(9);
        assert_eq!(s.changed().collect::<Vec<_>>(), [(&b"a"[..], Some(&9))]);
        assert_eq!((changed(&mut s, 1), changed(&mut s, 2)), (1, 0));
        *s.get_mut(a) = Some(10);
        *s.get_mut(b) = Some(1);
        assert_eq!(
            (changed(&mut s, 3), unapplied(&mut s), unapplied(&mut s)),
            (2, 2, 0)
        );
    }

    #[test]
    fn state_counts_as_changed_only_if_it_was() {
        let mut s = Cache::<u64>::new();
        set(&mut s, 1, 5);
        assert_eq!(changed(&mut s, 1), 1);
        let slot = s.want(&[1]);
        let value = s.take(slot);
        s.restore(slot, value, false);
        assert_eq!(s.get(slot), Some(&5));
        assert_eq!(changed(&mut s, 2), 0);
        s.restore(slot, None, true);
        assert_eq!(s.get(slot), None);
        assert_eq!(changed(&mut s, 3), 1);
    }

    #[test]
    fn evicts_only_what_the_database_has() {
        let mut s = Cache::<u64>::new();
        s.set_capacity(2);
        for i in 0..5 {
            set(&mut s, i, 1);
        }
        assert_eq!((changed(&mut s, 1), unapplied(&mut s)), (5, 5));
        assert!(!s.evict(0)); // not applied yet
        for i in 5..10 {
            set(&mut s, i, 2);
        }
        // Checkpoint 1 is applied. The keys of checkpoint 2 are still changing, which must not keep the
        // others in memory.
        assert!(s.evict(1));
        assert_eq!(s.len(), 5);
        assert_eq!((changed(&mut s, 2), unapplied(&mut s)), (5, 5));
        assert!(s.evict(2));
        assert_eq!(s.len(), 2);
        // Freed places are used again, and evicted keys are loaded again.
        for i in 0..5 {
            s.want(&[i]);
        }
        assert!(s.take_wanted().len() >= 3);
        assert!(s.entries.len() <= 10);
    }
}
