//! Typed state, held in memory and written to the task's database at each checkpoint.

use std::any::Any;
use std::cell::{OnceCell, RefCell};
use std::collections::BTreeMap;
use std::hash::BuildHasher;
use std::ops::{Bound, Range};

use bytes::{Bytes, BytesMut};
use smallvec::SmallVec;

use crate::index::{Index, soon};
use crate::output::When;
use crate::state::Changes;
use crate::{Result, Value};

/// Position of a key in a [`Cache`]. Valid until the end of the current chunk of records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot(u32);

impl Slot {
    pub(crate) const UNUSED: Slot = Slot(u32::MAX);
}

/// Short keys are stored inline, which saves a cache miss per lookup.
type ShortKey = SmallVec<[u8; 16]>;

struct Entry<V> {
    key: ShortKey,
    value: Option<V>,
    /// Checkpoint that contains the last change.
    epoch: u64,
    /// Changed since the last checkpoint, and listed in `dirty`.
    dirty: bool,
    /// Changed since the table was last written, and listed in `unsent` if somebody wants to know. Implies `dirty`.
    unsent: bool,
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
    index: Index,
    entries: Vec<Entry<V>>,
    free: Vec<u32>,
    wanted: Vec<u32>,
    dirty: Vec<u32>,
    unsent: Vec<u32>,
    /// The table is also written between two checkpoints.
    track: bool,
    unapplied: Vec<u32>,
    /// Entries to keep in memory.
    capacity: usize,
    hand: usize,
    /// Everything that is in the database is in memory too. So what is not here does not exist.
    complete: bool,
    /// Ranges of keys for which this is the case, by their first key.
    known: BTreeMap<Bytes, Option<Bytes>>,
    /// The entries by key, once somebody has asked for a range.
    order: OnceCell<BTreeMap<ShortKey, u32>>,
    missing: RefCell<Missing>,
    undo: Undo,
}

/// Keys from the first one up to the second one, which is not part of it. `None` is the end of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub from: Bytes,
    pub to: Option<Bytes>,
    /// So many entries are enough for now.
    pub limit: Option<usize>,
}

/// What somebody wanted to read but was not in memory.
#[derive(Default)]
struct Missing {
    keys: Vec<Bytes>,
    ranges: Vec<KeyRange>,
}

/// How to get back to where things were before a record.
#[derive(Default)]
struct Undo {
    on: bool,
    steps: Vec<Step>,
    /// Encoded values.
    buf: BytesMut,
}

enum Step {
    Created(u32),
    Changed {
        entry: u32,
        was_dirty: bool,
        was_unsent: bool,
        old: Option<Range<usize>>,
    },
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
            index: Index::default(),
            entries: Vec::new(),
            free: Vec::new(),
            wanted: Vec::new(),
            dirty: Vec::new(),
            unsent: Vec::new(),
            track: false,
            unapplied: Vec::new(),
            capacity: usize::MAX,
            hand: 0,
            complete: true,
            known: BTreeMap::new(),
            order: OnceCell::new(),
            missing: RefCell::default(),
            undo: Undo::default(),
        }
    }

    /// Makes sure that the key is loaded before processing starts.
    #[inline]
    pub fn want(&mut self, key: &[u8]) -> Slot {
        self.want_with(self.hash(key), key)
    }

    #[inline]
    fn hash(&self, key: &[u8]) -> u32 {
        let hash = self.hasher.hash_one(key);
        (hash ^ hash >> 32) as u32
    }

    #[inline]
    fn want_with(&mut self, hash: u32, key: &[u8]) -> Slot {
        let entries = &mut self.entries;
        if let Some(i) = self.index.find(hash, |i| *entries[i as usize].key == *key) {
            entries[i as usize].used = true;
            return Slot(i);
        }
        self.add(hash, key)
    }

    #[inline(never)]
    fn add(&mut self, hash: u32, key: &[u8]) -> Slot {
        let entry = Entry {
            key: SmallVec::from_slice(key),
            value: None,
            epoch: 0,
            dirty: false,
            unsent: false,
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
        self.index.insert(hash, i);
        if let Some(order) = self.order.get_mut() {
            order.insert(SmallVec::from_slice(key), i);
        }
        if self.undo.on {
            self.undo.steps.push(Step::Created(i));
        }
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

    fn position(&self, key: &[u8]) -> Option<u32> {
        let is_it = |i: u32| *self.entries[i as usize].key == *key;
        self.index.find(self.hash(key), is_it)
    }

    /// Looks up a key without loading it.
    pub(crate) fn find(&self, key: &[u8]) -> Option<&V> {
        self.entries[self.position(key)? as usize].value.as_ref()
    }

    /// The value of a key, or an error if it has to be loaded first. That is remembered, and the caller is called
    /// again.
    pub(crate) fn read(&self, key: &[u8]) -> Result<Option<&V>> {
        if let Some(i) = self.position(key) {
            return Ok(self.entries[i as usize].value.as_ref());
        }
        if self.complete || self.is_known(key, None) {
            return Ok(None);
        }
        self.missing
            .borrow_mut()
            .keys
            .push(Bytes::copy_from_slice(key));
        Err(not_loaded())
    }

    /// The place of a key, for changing its value, or an error if it has to be loaded first.
    pub(crate) fn slot(&mut self, key: &[u8]) -> Result<Slot> {
        if let Some(i) = self.position(key) {
            self.entries[i as usize].used = true;
            return Ok(Slot(i));
        }
        self.read(key)?;
        let wanted = self.wanted.len();
        let slot = self.want(key);
        self.wanted.truncate(wanted);
        Ok(slot)
    }

    pub(crate) fn value(&self, slot: Slot) -> Option<&V> {
        self.entries[slot.0 as usize].value.as_ref()
    }

    /// Whether it has changed since the last checkpoint.
    pub(crate) fn is_dirty(&self, slot: Slot) -> bool {
        self.entries[slot.0 as usize].dirty
    }

    /// The same for all entries in a range, in the order of their keys.
    pub(crate) fn read_range(&self, range: KeyRange) -> Result<impl Iterator<Item = (&[u8], &V)>> {
        if !self.complete && !self.is_known(&range.from, Some(&range.to)) {
            self.missing.borrow_mut().ranges.push(range);
            return Err(not_loaded());
        }
        Ok(self.entries_of(&range.from, range.to.as_deref()))
    }

    /// What is in memory of a range.
    fn entries_of<'a>(
        &'a self,
        from: &[u8],
        to: Option<&[u8]>,
    ) -> impl Iterator<Item = (&'a [u8], &'a V)> + use<'a, V> {
        let order = self.order.get_or_init(|| {
            let used = self.entries.iter().enumerate().filter(|(_, e)| !e.free);
            used.map(|(i, e)| (e.key.clone(), i as u32)).collect()
        });
        // `BTreeMap::range` panics if the end is before the start.
        let empty = to.is_some_and(|to| to <= from);
        let to = to.map_or(Bound::Unbounded, Bound::Excluded);
        let entries = (!empty).then(|| order.range::<[u8], _>((Bound::Included(from), to)));
        entries.into_iter().flatten().filter_map(|(k, i)| {
            let value = self.entries[*i as usize].value.as_ref()?;
            Some((&k[..], value))
        })
    }

    /// The keys of the first `n` entries in a range. Not more than those are loaded.
    pub(crate) fn first_keys(&self, from: &[u8], to: &[u8], n: usize) -> Result<Vec<Bytes>> {
        let mut end = Bytes::copy_from_slice(from);
        let mut all = self.complete;
        // Pieces that were loaded one after the other.
        while !all && end < to {
            let upto = Bound::Included(&end[..]);
            let before = self
                .known
                .range::<[u8], _>((Bound::Unbounded, upto))
                .next_back();
            match before {
                Some((_, None)) => all = true,
                Some((_, Some(next))) if *next > end => end = next.clone(),
                _ => break,
            }
        }
        all |= end >= to;
        let known = match all {
            true => to,
            false => &end[..],
        };
        let keys = self.entries_of(from, Some(known)).take(n);
        let keys: Vec<_> = keys.map(|(k, _)| Bytes::copy_from_slice(k)).collect();
        if all || keys.len() == n {
            return Ok(keys);
        }
        self.missing.borrow_mut().ranges.push(KeyRange {
            from: end,
            to: Some(Bytes::copy_from_slice(to)),
            limit: Some(n - keys.len()),
        });
        Err(not_loaded())
    }

    /// Changes everything that has changed since the last checkpoint once more.
    pub(crate) fn changed_mut(&mut self, when: When, mut f: impl FnMut(&[u8], &mut Option<V>)) {
        let list = match when {
            When::Early if self.track => &self.unsent,
            When::Early | When::Late => &self.dirty,
        };
        for i in list {
            let e = &mut self.entries[*i as usize];
            f(&e.key, &mut e.value);
        }
    }

    fn list(&self, when: When) -> &[u32] {
        match when {
            When::Early if self.track => &self.unsent,
            // Nothing was written since the last checkpoint.
            When::Early | When::Late => &self.dirty,
        }
    }

    /// Whether a key, or everything from there up to `to`, is in memory if it exists.
    fn is_known(&self, from: &[u8], to: Option<&Option<Bytes>>) -> bool {
        let mut before = self
            .known
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(from)));
        let Some((_, end)) = before.next_back() else {
            return false;
        };
        match (end, to) {
            (None, _) => true,
            (Some(end), None) => from < &end[..],
            (Some(end), Some(to)) => to.as_ref().is_some_and(|to| to <= end),
        }
    }

    fn remember(&mut self, slot: Slot) {
        let e = &self.entries[slot.0 as usize];
        let buf = &mut self.undo.buf;
        let old = e.value.as_ref().map(|v| {
            let at = buf.len();
            v.write(buf);
            at..buf.len()
        });
        self.undo.steps.push(Step::Changed {
            entry: slot.0,
            was_dirty: e.dirty,
            was_unsent: e.unsent,
            old,
        });
    }

    fn remove(&mut self, i: u32) {
        let hash = self.hash(&self.entries[i as usize].key);
        self.index.remove(hash, i);
        let e = &mut self.entries[i as usize];
        if let Some(order) = self.order.get_mut() {
            order.remove(&e.key);
        }
        (e.free, e.value, e.key) = (true, None, SmallVec::new());
        self.free.push(i);
    }

    #[cfg(test)]
    fn get(&self, slot: Slot) -> Option<&V> {
        self.entries[slot.0 as usize].value.as_ref()
    }

    /// Access for changing the value. Setting it to `None` deletes the key.
    #[inline]
    pub fn get_mut(&mut self, slot: Slot) -> &mut Option<V> {
        if self.undo.on {
            self.remember(slot);
        }
        self.mark(slot);
        &mut self.entries[slot.0 as usize].value
    }

    /// Takes the value out, to put it back with `restore`.
    #[inline]
    pub(crate) fn take(&mut self, slot: Slot) -> Option<V> {
        if self.undo.on {
            self.remember(slot);
        }
        self.entries[slot.0 as usize].value.take()
    }

    #[inline]
    pub(crate) fn restore(&mut self, slot: Slot, value: Option<V>, changed: bool) {
        if changed {
            self.mark(slot);
        }
        self.entries[slot.0 as usize].value = value;
    }

    fn mark(&mut self, slot: Slot) {
        let e = &mut self.entries[slot.0 as usize];
        if !e.unsent {
            e.unsent = true;
            if self.track {
                self.unsent.push(slot.0);
            }
            if !e.dirty {
                e.dirty = true;
                self.dirty.push(slot.0);
            }
        }
    }

    /// Everything that changed since the last checkpoint, or since the table was last written.
    pub(crate) fn changed(&self, when: When) -> impl Iterator<Item = (&[u8], Option<&V>)> {
        let list = self.list(when);
        list.iter().enumerate().map(|(n, i)| {
            soon_of(&self.entries, list, n);
            let e = &self.entries[*i as usize];
            (&*e.key, e.value.as_ref())
        })
    }
}

/// So many entries are loaded into the cache of the processor at the same time.
pub(crate) const AHEAD: usize = 8;

/// Those entries are all over the memory. When it is the turn of number `n` in the list, the one after a few others is needed
/// soon.
#[inline]
fn soon_of<V>(entries: &[Entry<V>], list: &[u32], n: usize) {
    if let Some(i) = list.get(n + AHEAD) {
        entry_soon(&entries[*i as usize]);
    }
}

#[inline]
fn entry_soon<V>(e: &Entry<V>) {
    soon(&e.key);
    // It can be larger than one line of the cache, and not only starts anywhere in it.
    soon(&e.used);
}

pub(crate) fn not_loaded() -> crate::Error {
    anyhow::anyhow!("not in memory yet: return this error, and the function is called again")
}

/// What the runtime needs from a store, whatever its value type is.
pub trait StateStore: Any + Send {
    /// Makes sure that the key is loaded before processing starts.
    fn want(&mut self, key: &[u8]) -> Slot;
    /// The same for many of them, which is faster.
    fn want_all(&mut self, keys: &[&[u8]], slots: &mut Vec<Slot>);
    /// It is needed in a moment.
    #[doc(hidden)]
    fn soon(&self, slot: Slot);
    #[doc(hidden)]
    fn tick_slot(&mut self, key: &[u8]) -> Slot;
    #[doc(hidden)]
    fn dirty(&self) -> bool;
    /// From here on, remember what has changed since `sent`.
    #[doc(hidden)]
    fn track(&mut self);
    #[doc(hidden)]
    fn unsent(&self) -> bool;
    #[doc(hidden)]
    fn sent(&mut self);
    fn set_capacity(&mut self, entries: usize);
    /// Keys that have to be loaded, and forgets them.
    fn take_wanted(&mut self) -> Vec<(Slot, Bytes)>;
    fn loaded(&mut self, slot: Slot, value: Option<&[u8]>) -> Result<()>;
    /// Adds entries from the database, which can be old ones. What is in memory already is newer, and stays. Returns
    /// false if there is no room for all of them.
    fn preload(&mut self, entries: &[(&[u8], &[u8])]) -> Result<bool>;
    /// Adds everything that changed since the last checkpoint.
    fn collect_changes(&mut self, epoch: u64, store: u8, changes: &mut Changes);
    /// Adds everything that changed since the last call of this method. Only right after
    /// `collect_changes`, so that nothing is in there that is not part of a checkpoint.
    fn collect_unapplied(&mut self, store: u8, changes: &mut Changes);
    /// Drops entries above the capacity, except those that changed after the checkpoint `applied`:
    /// the database does not have them yet. Returns whether it dropped anything.
    fn evict(&mut self, applied: u64) -> bool;
    /// Whether everything in the database is in memory too.
    fn set_complete(&mut self, complete: bool);
    /// From here on, changes can be undone.
    fn begin(&mut self);
    /// The changes since `begin` stay.
    fn commit(&mut self);
    /// Undoes all changes since `begin`.
    fn rollback(&mut self) -> Result<()>;
    /// Whether somebody has asked for something that was not in memory.
    fn is_missing(&self) -> bool;
    /// Wants the keys that were missing, and returns the ranges.
    fn want_missing(&mut self) -> Vec<KeyRange>;
    /// Adds an entry of a range from the database. What is in memory already is newer, and stays.
    fn loaded_entry(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
    /// All entries of the range are in memory now.
    fn loaded_range(&mut self, range: KeyRange);
    fn len(&self) -> usize;
}

impl<V: Value> StateStore for Cache<V> {
    fn dirty(&self) -> bool {
        !self.dirty.is_empty()
    }

    fn tick_slot(&mut self, key: &[u8]) -> Slot {
        // Unlike a prefetched record, a tick can introduce a key in the middle of a call.
        // Record a miss first. The tentative slot is rolled back before loading that key.
        let _ = self.read(key);
        let n = self.wanted.len();
        let slot = self.want(key);
        self.wanted.truncate(n);
        slot
    }

    #[inline]
    fn want(&mut self, key: &[u8]) -> Slot {
        Cache::want(self, key)
    }

    fn want_all(&mut self, keys: &[&[u8]], slots: &mut Vec<Slot>) {
        const TOGETHER: usize = 32;
        for keys in keys.chunks(TOGETHER) {
            let mut hashes = [0; TOGETHER];
            for (hash, key) in hashes.iter_mut().zip(keys) {
                *hash = self.hash(key);
                self.index.soon(*hash);
            }
            for hash in &hashes[..keys.len()] {
                // Most likely it is the first one with this hash.
                if let Some(i) = self.index.find(*hash, |_| true) {
                    entry_soon(&self.entries[i as usize]);
                }
            }
            for (hash, key) in hashes.iter().zip(keys) {
                slots.push(self.want_with(*hash, key));
            }
        }
    }

    #[inline]
    fn soon(&self, slot: Slot) {
        entry_soon(&self.entries[slot.0 as usize]);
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

    fn preload(&mut self, entries: &[(&[u8], &[u8])]) -> Result<bool> {
        let hashes: Vec<_> = entries.iter().map(|(key, _)| self.hash(key)).collect();
        for (n, ((key, value), hash)) in entries.iter().zip(&hashes).enumerate() {
            if let Some(hash) = hashes.get(n + AHEAD) {
                self.index.soon(*hash);
            }
            let is_it = |i: u32| *self.entries[i as usize].key == **key;
            if self.index.find(*hash, is_it).is_some() {
                continue;
            }
            if self.len() >= self.capacity {
                return Ok(false);
            }
            let slot = self.add(*hash, key);
            self.wanted.pop();
            self.loaded(slot, Some(value))?;
        }
        Ok(true)
    }

    fn collect_changes(&mut self, epoch: u64, store: u8, changes: &mut Changes) {
        let dirty = std::mem::take(&mut self.dirty);
        for (n, &i) in dirty.iter().enumerate() {
            soon_of(&self.entries, &dirty, n);
            let e = &mut self.entries[i as usize];
            (e.dirty, e.unsent) = (false, false);
            e.epoch = epoch;
            if !e.unapplied {
                e.unapplied = true;
                self.unapplied.push(i);
            }
            changes.push(store, &e.key, e.value.as_ref());
        }
        self.dirty = dirty;
        self.dirty.clear();
    }

    fn track(&mut self) {
        self.track = true;
    }

    fn unsent(&self) -> bool {
        !self.unsent.is_empty()
    }

    fn sent(&mut self) {
        for i in self.unsent.drain(..) {
            self.entries[i as usize].unsent = false;
        }
    }

    fn collect_unapplied(&mut self, store: u8, changes: &mut Changes) {
        debug_assert!(self.dirty.is_empty());
        let unapplied = std::mem::take(&mut self.unapplied);
        for (n, &i) in unapplied.iter().enumerate() {
            soon_of(&self.entries, &unapplied, n);
            let e = &mut self.entries[i as usize];
            e.unapplied = false;
            changes.push(store, &e.key, e.value.as_ref());
        }
        self.unapplied = unapplied;
        self.unapplied.clear();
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
            self.remove(self.hand as u32);
        }
        let dropped = self.len() < before;
        if dropped {
            self.known.clear();
        }
        dropped
    }

    fn set_complete(&mut self, complete: bool) {
        self.complete = complete;
    }

    fn begin(&mut self) {
        self.undo.on = true;
    }

    fn commit(&mut self) {
        self.undo.on = false;
        self.undo.steps.clear();
        self.undo.buf.clear();
    }

    fn rollback(&mut self) -> Result<()> {
        // In reverse, so each step finds what it has left behind.
        while let Some(step) = self.undo.steps.pop() {
            match step {
                Step::Created(i) => self.remove(i),
                Step::Changed {
                    entry,
                    was_dirty,
                    was_unsent,
                    old,
                } => {
                    let e = &mut self.entries[entry as usize];
                    e.value = old.map(|at| V::read(&self.undo.buf[at])).transpose()?;
                    if e.unsent && !was_unsent {
                        e.unsent = false;
                        if self.track {
                            let last = self.unsent.pop();
                            debug_assert_eq!(last, Some(entry));
                        }
                    }
                    if e.dirty && !was_dirty {
                        e.dirty = false;
                        let last = self.dirty.pop();
                        debug_assert_eq!(last, Some(entry));
                    }
                }
            }
        }
        self.commit();
        Ok(())
    }

    fn is_missing(&self) -> bool {
        let missing = self.missing.borrow();
        !missing.keys.is_empty() || !missing.ranges.is_empty()
    }

    fn want_missing(&mut self) -> Vec<KeyRange> {
        let missing = self.missing.take();
        for key in &missing.keys {
            self.want(key);
        }
        missing.ranges
    }

    fn loaded_entry(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if self.position(key).is_none() {
            let wanted = self.wanted.len();
            let slot = self.want(key);
            self.wanted.truncate(wanted);
            self.loaded(slot, Some(value))?;
        }
        Ok(())
    }

    fn loaded_range(&mut self, range: KeyRange) {
        let known = self.known.entry(range.from).or_insert(range.to.clone());
        if known.is_some() && (range.to.is_none() || *known < range.to) {
            *known = range.to;
        }
    }

    fn len(&self) -> usize {
        self.entries.len() - self.free.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Any sequence of operations, with entries that come and go, does the same as a plain map.
    #[test]
    fn is_like_a_map_that_is_always_in_memory() {
        for seed in 0..300 {
            let mut random = fastrand::Rng::with_seed(seed);
            // The database, which gets changes when they are applied, and what everything should be.
            let mut db = BTreeMap::<Vec<u8>, u64>::new();
            let mut model = db.clone();
            for k in 0..random.u8(..30) {
                db.insert(vec![k], k.into());
            }
            model.extend(db.clone());
            let mut s = Cache::<u64>::new();
            s.set_complete(false);
            s.set_capacity(random.usize(..12));
            for epoch in 1..15 {
                for _ in 0..random.usize(..12) {
                    record(&mut s, &mut db, &mut model, &mut random);
                }
                let (mut c, mut all) = (Changes::default(), Changes::default());
                s.collect_changes(epoch, 1, &mut c);
                s.collect_unapplied(1, &mut all);
                for (key, value) in all.freeze().iter() {
                    let key = key[1..].to_vec();
                    match value {
                        Some(v) => db.insert(key, u64::read(&v).unwrap()),
                        None => db.remove(&key),
                    };
                }
                assert_eq!(db, model, "seed {seed}");
                s.evict(epoch);
            }
        }
    }

    /// A function that reads and writes until it is through, like the engine does it.
    fn record(
        s: &mut Cache<u64>,
        db: &mut BTreeMap<Vec<u8>, u64>,
        model: &mut BTreeMap<Vec<u8>, u64>,
        random: &mut fastrand::Rng,
    ) {
        let seed = random.u64(..);
        for attempt in 0.. {
            assert!(attempt < 20);
            let mut random = fastrand::Rng::with_seed(seed);
            let mut now = model.clone();
            s.begin();
            for _ in 0..random.usize(1..6) {
                let key = vec![random.u8(..32)];
                match random.u8(..5) {
                    0 => match s.read(&key) {
                        Ok(v) => assert_eq!(v, now.get(&key)),
                        Err(_) => break,
                    },
                    1 => {
                        s.put(&key, None);
                        now.remove(&key);
                    }
                    2 => {
                        let to = random.bool().then(|| vec![random.u8(..32)]);
                        let range = KeyRange {
                            from: key.clone().into(),
                            to: to.clone().map(Into::into),
                            limit: None,
                        };
                        let Ok(got) = s.read_range(range) else { break };
                        let inside = |k: &Vec<u8>| *k >= key && to.as_ref().is_none_or(|t| k < t);
                        let got: Vec<_> = got.map(|(k, v)| (k.to_vec(), *v)).collect();
                        let want = now.clone().into_iter().filter(|(k, _)| inside(k));
                        assert_eq!(got, want.collect::<Vec<_>>());
                    }
                    _ => {
                        let value = random.u64(..100);
                        s.put(&key, Some(value));
                        now.insert(key, value);
                    }
                }
            }
            if !s.is_missing() {
                // Sometimes nothing is missing, but it was only a look ahead.
                if attempt == 0 && random.bool() {
                    s.rollback().unwrap();
                    continue;
                }
                s.commit();
                *model = now;
                return;
            }
            s.rollback().unwrap();
            for range in s.want_missing() {
                for (k, v) in db.range(range.from.to_vec()..) {
                    if range.to.as_ref().is_none_or(|to| k[..] < to[..]) {
                        s.loaded_entry(k, &v.to_be_bytes()).unwrap();
                    }
                }
                s.loaded_range(range);
            }
            for (slot, key) in s.take_wanted() {
                let value = db.get(&key[..]).map(|v| v.to_be_bytes());
                s.loaded(slot, value.as_ref().map(|v| &v[..])).unwrap();
            }
        }
    }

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
        assert_eq!(
            s.changed(When::Late).collect::<Vec<_>>(),
            [(&b"a"[..], Some(&9))]
        );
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
