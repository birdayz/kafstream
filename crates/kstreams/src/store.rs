//! Typed state, held in memory and written to the task's database at each checkpoint.

use std::any::Any;
use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;
use std::ops::{Bound, Range};

use bytes::{Bytes, BytesMut};
use opentelemetry::trace::SpanContext;
use smallvec::SmallVec;

use crate::index::{Index, soon};
use crate::memory::OLDEST;
use crate::output::When;
use crate::segments::{SEGMENT, Segments};
use crate::state::Changes;
use crate::telemetry::{Cause, add_cause};
use crate::{Result, Value};

/// Position of a key in a [`Cache`]. Valid until the end of the current chunk of records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot(u32);

impl Slot {
    pub(crate) const UNUSED: Slot = Slot(u32::MAX);
}

/// Each run has other hashes, and how much memory the index needs depends on them. In a simulation, all runs are the same.
#[cfg(not(feature = "simulation"))]
type Hasher = foldhash::fast::RandomState;
#[cfg(feature = "simulation")]
type Hasher = foldhash::fast::FixedState;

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
    free: bool,
    /// When it was used last, in ticks (`Memory::tick`). This starts again from zero after two hours.
    used: u16,
}

/// One entry of many, to find out how old they are.
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    /// Ticks since it was used.
    pub age: u16,
    /// How many bytes it stands for.
    pub bytes: u64,
}

/// A key-value store. `None` stands for a key that does not exist.
///
/// Reading from object storage is asynchronous and processing is not. So a processor first says which
/// keys it needs with [`want`](Self::want), and finds them loaded when it processes the records.
pub struct Cache<V> {
    hasher: Hasher,
    index: Index,
    entries: Segments<Entry<V>>,
    free: Vec<u32>,
    wanted: Vec<u32>,
    dirty: Vec<u32>,
    unsent: Vec<u32>,
    /// The table is also written between two checkpoints.
    track: bool,
    unapplied: Vec<u32>,
    now: u16,
    /// Bytes that an entry has elsewhere, on average.
    elsewhere: usize,
    /// Where the search for old entries goes on.
    hand: usize,
    /// Everything that is in the database is in memory too. So what is not here does not exist.
    complete: bool,
    /// Ranges of keys for which this is the case, by their first key.
    known: BTreeMap<Bytes, Option<Bytes>>,
    /// The entries by key, once somebody has asked for a range.
    order: OnceCell<BTreeMap<ShortKey, u32>>,
    missing: RefCell<Missing>,
    undo: Undo,
    /// `None` if none of the changes since the last checkpoint comes from a record with a trace.
    traced: Option<Box<ChangedBy>>,
}

/// Which records with a trace have changed an entry, for the spans of the results.
#[derive(Default)]
struct ChangedBy {
    now: Option<SpanContext>,
    /// By the place of the entry, and whether the change was sent before the checkpoint.
    entries: HashMap<u32, Vec<(SpanContext, bool)>>,
}

impl ChangedBy {
    fn note(&mut self, entry: u32) {
        let Some(now) = &self.now else {
            return;
        };
        let all = self.entries.entry(entry).or_default();
        if all.last().is_none_or(|(last, _)| last != now) {
            add_cause(all, (now.clone(), false));
        }
    }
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
            entries: Segments::new(),
            free: Vec::new(),
            wanted: Vec::new(),
            dirty: Vec::new(),
            unsent: Vec::new(),
            track: false,
            unapplied: Vec::new(),
            now: 0,
            elsewhere: 0,
            hand: 0,
            complete: true,
            known: BTreeMap::new(),
            order: OnceCell::new(),
            missing: RefCell::default(),
            undo: Undo::default(),
            traced: None,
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
            entries[i as usize].used = self.now;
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
            free: false,
            used: self.now,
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
            self.entries[i as usize].used = self.now;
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
        let to = Bytes::copy_from_slice(to);
        let first = self.first(&Bytes::copy_from_slice(from), Some(&to), n)?;
        Ok((first.iter())
            .map(|(k, _)| Bytes::copy_from_slice(k))
            .collect())
    }

    /// The first `n` entries in a range. Not more than those are loaded.
    pub(crate) fn first(
        &self,
        from: &Bytes,
        to: Option<&Bytes>,
        n: usize,
    ) -> Result<Vec<(&[u8], &V)>> {
        let mut end = from.clone();
        let is_over = |end: &Bytes| to.is_some_and(|to| end >= to);
        let mut all = self.complete;
        // Pieces that were loaded one after the other.
        while !all && !is_over(&end) {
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
        all |= is_over(&end);
        let known = match all {
            true => to,
            false => Some(&end),
        };
        let known = known.map(|k| &k[..]);
        let entries: Vec<_> = self.entries_of(from, known).take(n).collect();
        if all || entries.len() == n {
            return Ok(entries);
        }
        self.missing.borrow_mut().ranges.push(KeyRange {
            from: end,
            to: to.cloned(),
            limit: Some(n - entries.len()),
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
        if let Some(traced) = &mut self.traced {
            traced.entries.remove(&i);
        }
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
        if let Some(traced) = &mut self.traced {
            traced.note(slot.0);
        }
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

    /// The records with a trace that have changed this entry, since the table was last written.
    pub(crate) fn cause(&self, when: When, key: &[u8]) -> Option<Cause> {
        let traced = self.traced.as_ref()?;
        let all = traced.entries.get(&self.position(key)?)?;
        let new = all
            .iter()
            .filter(|(_, was_sent)| when == When::Late || !was_sent);
        Cause::changes(new.map(|(by, _)| by.clone()).collect())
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
fn soon_of<V>(entries: &Segments<Entry<V>>, list: &[u32], n: usize) {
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
    /// From here on, changes come from this record.
    #[doc(hidden)]
    fn changes_come_from(&mut self, by: Option<&SpanContext>);
    /// The time from here on.
    fn at(&mut self, tick: u16);
    /// How many bytes it has in memory, about.
    fn held(&self) -> u64;
    /// How much of it was changed since the last checkpoint.
    fn unsaved(&self) -> u64;
    /// Some entries that are chosen at random.
    fn sample(&mut self, random: &mut fastrand::Rng, samples: &mut Vec<Sample>);
    /// Keys that have to be loaded, and forgets them.
    fn take_wanted(&mut self) -> Vec<(Slot, Bytes)>;
    fn loaded(&mut self, slot: Slot, value: Option<&[u8]>) -> Result<()>;
    /// Adds entries from the database, which can be old ones. What is in memory already is newer, and stays.
    fn preload(&mut self, entries: &[(&[u8], &[u8])]) -> Result<()>;
    /// Adds everything that changed since the last checkpoint.
    fn collect_changes(&mut self, epoch: u64, store: u8, changes: &mut Changes);
    /// Adds everything that changed since the last call of this method. Only right after
    /// `collect_changes`, so that nothing is in there that is not part of a checkpoint.
    fn collect_unapplied(&mut self, store: u8, changes: &mut Changes);
    /// Drops entries that were not used for so many ticks, except those that changed after the checkpoint `applied`: the
    /// database does not have them yet. Looks at `most` of them, and goes on there the next time. `more` gets the bytes
    /// of each one that is gone, and says whether to go on. Returns whether something is only in the database now.
    fn drop_old(
        &mut self,
        applied: u64,
        age: u16,
        most: usize,
        more: &mut dyn FnMut(u64) -> bool,
    ) -> bool;
    /// Gives back memory of entries that are gone, if there is enough of it.
    fn shrink(&mut self);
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

    fn at(&mut self, tick: u16) {
        self.now = tick;
    }

    fn held(&self) -> u64 {
        let order = self
            .order
            .get()
            .map_or(0, |o| o.len() * 2 * size_of::<ShortKey>());
        let entries = self.len() * (size_of::<Entry<V>>() + self.elsewhere);
        (entries + self.index.bytes() + order) as u64
    }

    fn unsaved(&self) -> u64 {
        (self.dirty.len() * (size_of::<Entry<V>>() + self.elsewhere)) as u64
    }

    fn sample(&mut self, random: &mut fastrand::Rng, samples: &mut Vec<Sample>) {
        const SAMPLES: usize = 100;
        /// It takes too long to look at many large values.
        const ENOUGH: usize = 1 << 20;
        if self.len() == 0 {
            return;
        }
        let from = samples.len();
        // What has nothing to clean up has no memory elsewhere.
        let has_more = std::mem::needs_drop::<V>();
        let mut elsewhere = 0;
        let mut buf = BytesMut::new();
        for _ in 0..2 * SAMPLES {
            let e = &self.entries[random.usize(..self.entries.len())];
            if e.free {
                continue;
            }
            if e.key.spilled() {
                elsewhere += e.key.len();
            }
            if let Some(value) = e.value.as_ref().filter(|_| has_more) {
                buf.clear();
                value.write(&mut buf);
                elsewhere += buf.len();
            }
            let age = self.now.wrapping_sub(e.used);
            samples.push(Sample { age, bytes: 0 });
            if samples.len() == from + SAMPLES || elsewhere > ENOUGH {
                break;
            }
        }
        let count = samples.len() - from;
        if let Some(each) = elsewhere.checked_div(count) {
            self.elsewhere = each;
            let bytes = self.held() / count as u64;
            samples[from..].iter_mut().for_each(|s| s.bytes = bytes);
        }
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

    fn preload(&mut self, entries: &[(&[u8], &[u8])]) -> Result<()> {
        let hashes: Vec<_> = entries.iter().map(|(key, _)| self.hash(key)).collect();
        for (n, ((key, value), hash)) in entries.iter().zip(&hashes).enumerate() {
            if let Some(hash) = hashes.get(n + AHEAD) {
                self.index.soon(*hash);
            }
            let is_it = |i: u32| *self.entries[i as usize].key == **key;
            if self.index.find(*hash, is_it).is_some() {
                continue;
            }
            let slot = self.add(*hash, key);
            self.wanted.pop();
            self.loaded(slot, Some(value))?;
        }
        Ok(())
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
        self.traced = None;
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
            let traced = self.traced.as_mut();
            if let Some(all) = traced.and_then(|t| t.entries.get_mut(&i)) {
                all.iter_mut().for_each(|(_, was_sent)| *was_sent = true);
            }
        }
    }

    fn changes_come_from(&mut self, by: Option<&SpanContext>) {
        if by.is_some() || self.traced.is_some() {
            self.traced.get_or_insert_default().now = by.cloned();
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

    fn drop_old(
        &mut self,
        applied: u64,
        age: u16,
        most: usize,
        more: &mut dyn FnMut(u64) -> bool,
    ) -> bool {
        // Nobody holds a slot between two chunks, but keys that wait to be loaded would get lost.
        if !self.wanted.is_empty() {
            return false;
        }
        let mut dropped = false;
        let bytes = (size_of::<Entry<V>>() + self.elsewhere + 12) as u64;
        for _ in 0..most.min(self.entries.len()) {
            self.hand = (self.hand + 1) % self.entries.len();
            let e = &mut self.entries[self.hand];
            if e.free {
                continue;
            }
            let not_used = self.now.wrapping_sub(e.used);
            if not_used > OLDEST {
                // Otherwise it would look new again after another hour.
                e.used = self.now.wrapping_sub(OLDEST);
            }
            if not_used < age || e.dirty || e.unapplied || e.epoch > applied {
                continue;
            }
            // Whoever does not exist is not missed.
            dropped |= e.value.is_some();
            self.remove(self.hand as u32);
            if !more(bytes) {
                break;
            }
        }
        if dropped {
            self.known.clear();
        }
        dropped
    }

    fn shrink(&mut self) {
        /// Moving entries takes time.
        const AT_ONCE: usize = 16;
        let spare = self.free.len() / SEGMENT;
        let lists = [&self.wanted, &self.dirty, &self.unsent, &self.unapplied];
        // Those have the places of entries in them.
        let quiet = lists.iter().all(|l| l.is_empty()) && !self.undo.on;
        if !quiet || spare == 0 || self.free.len() < self.entries.len() / 8 {
            return;
        }
        let keep = self.entries.segments() - spare.min(AT_ONCE);
        let end = keep * SEGMENT;
        self.free.retain(|i| (*i as usize) < end);
        for old in end..self.entries.len() {
            let e = &mut self.entries[old];
            if e.free {
                continue;
            }
            let gone = Entry {
                key: SmallVec::new(),
                value: None,
                epoch: 0,
                dirty: false,
                unsent: false,
                unapplied: false,
                free: true,
                used: 0,
            };
            let e = std::mem::replace(e, gone);
            let new = self
                .free
                .pop()
                .expect("there are more free places than that");
            self.index.replace(self.hash(&e.key), old as u32, new);
            if let Some(order) = self.order.get_mut() {
                order.insert(e.key.clone(), new);
            }
            self.entries[new as usize] = e;
        }
        self.entries.truncate(keep);
        self.free.shrink_to(self.free.len() * 2);
        self.hand = 0;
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

    impl<V: Value> Cache<V> {
        fn drop_all(&mut self, applied: u64, age: u16, down_to: u64) -> bool {
            let mut left = self.held().saturating_sub(down_to);
            self.drop_old(applied, age, usize::MAX, &mut |bytes| {
                left = left.saturating_sub(bytes);
                left > 0
            })
        }
    }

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
            let most = random.u64(..12) * 60;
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
                s.at(epoch as u16);
                if s.drop_all(epoch, random.u16(..3), most) {
                    s.set_complete(false);
                }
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
    fn drops_only_what_the_database_has() {
        let mut s = Cache::<u64>::new();
        for i in 0..5 {
            set(&mut s, i, 1);
        }
        assert_eq!((changed(&mut s, 1), unapplied(&mut s)), (5, 5));
        assert!(!s.drop_all(0, 0, 0)); // not applied yet
        for i in 5..10 {
            set(&mut s, i, 2);
        }
        // Checkpoint 1 is applied. The keys of checkpoint 2 are still changing, which must not keep the
        // others in memory.
        assert!(s.drop_all(1, 0, 0));
        assert_eq!(s.len(), 5);
        assert_eq!((changed(&mut s, 2), unapplied(&mut s)), (5, 5));
        assert!(s.drop_all(2, 0, s.held() - 100));
        assert_eq!(s.len(), 3);
        // Freed places are used again, and dropped keys are loaded again.
        for i in 0..5 {
            s.want(&[i]);
        }
        assert!(s.take_wanted().len() >= 3);
        assert!(s.entries.len() <= 10);
    }

    #[test]
    fn drops_what_was_not_used_for_long() {
        let mut s = Cache::<u64>::new();
        for i in 0..100 {
            s.at((u16::MAX - 50).wrapping_add(i));
            set(&mut s, i as u8, 1);
        }
        // A key that does not exist can go too, and is not missed.
        set(&mut s, 200, 1);
        *s.get_mut(Slot(100)) = None;
        assert_eq!((changed(&mut s, 1), unapplied(&mut s)), (101, 101));
        s.at(48 + 30);
        assert!(s.drop_all(1, 80, 0));
        assert_eq!(s.len(), 101 - 50);
        assert!(s.find(&[49]).is_none() && s.find(&[50]).is_some());
        // The first one after an hour, and the others stay old even if nobody looks for a long time.
        s.at(30 + OLDEST + 100);
        assert!(!s.drop_all(1, u16::MAX, 0));
        s.at(30 + OLDEST + 100 + OLDEST);
        s.drop_all(1, u16::MAX, 0);
        s.at(60_000);
        let mut samples = Vec::new();
        s.sample(&mut fastrand::Rng::with_seed(1), &mut samples);
        assert!(samples.iter().all(|s| s.age >= OLDEST));
        assert!(s.drop_all(1, OLDEST, 0));
        assert_eq!(s.len(), 0);
    }

    #[test]
    fn gives_memory_back() {
        let mut s = Cache::<Vec<u8>>::new();
        let key = |i: u32| format!("a key that is longer than sixteen bytes {i}").into_bytes();
        let n = 10 * SEGMENT as u32;
        for i in 0..n {
            s.at((i * 100 / n) as u16);
            s.put(&key(i), Some(vec![1; 100]));
        }
        let all = KeyRange {
            from: Bytes::new(),
            to: None,
            limit: None,
        };
        assert_eq!(s.read_range(all.clone()).unwrap().count(), n as usize);
        let mut c = Changes::default();
        s.collect_changes(1, 1, &mut c);
        s.shrink();
        assert_eq!(s.entries.segments(), 10);
        let mut c = Changes::default();
        s.collect_unapplied(1, &mut c);
        s.sample(&mut fastrand::Rng::with_seed(1), &mut Vec::new());
        // What is really there: key, value, entry, and two places in the index at least.
        let least = n as u64 * (45 + 100 + size_of::<Entry<Vec<u8>>>() as u64);
        assert!(
            (least..least * 3 / 2).contains(&s.held()),
            "{} {least}",
            s.held()
        );
        s.drop_all(1, 30, 0);
        s.shrink();
        assert_eq!(s.entries.segments(), 3);
        assert!(s.held() < least / 2);
        for i in 0..n {
            assert_eq!(s.find(&key(i)).is_some(), i * 100 / n > 69, "{i}");
        }
        assert_eq!(s.read_range(all).unwrap().count(), s.len());
    }
}
