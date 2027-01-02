//! Typed state, held in memory and written to the task's database at each checkpoint.

use std::any::Any;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;
use std::ops::{Bound, Deref};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU16, Ordering::Relaxed};

use atomic_refcell::AtomicRefCell;
use bytes::{Bytes, BytesMut};
use opentelemetry::trace::SpanContext;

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

/// Room for the key, a length and a tag in the space of a Vec on a 64-bit machine. Unlike a Vec, the key never grows.
const INLINE: usize = 22;

#[derive(Clone, PartialEq, Eq)]
enum ShortKey {
    Inline(u8, [u8; INLINE]),
    Long(Box<[u8]>),
}

impl ShortKey {
    fn new(key: &[u8]) -> Self {
        if key.len() > INLINE {
            return Self::Long(key.into());
        }
        let mut bytes = [0; INLINE];
        bytes[..key.len()].copy_from_slice(key);
        Self::Inline(key.len() as u8, bytes)
    }

    fn spilled(&self) -> bool {
        matches!(self, Self::Long(_))
    }
}

impl Deref for ShortKey {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Inline(n, bytes) => &bytes[..*n as usize],
            Self::Long(bytes) => bytes,
        }
    }
}

// The range index orders by the bytes, not by length or where they are stored.
impl std::borrow::Borrow<[u8]> for ShortKey {
    fn borrow(&self) -> &[u8] {
        self
    }
}

impl Ord for ShortKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self[..].cmp(&other[..])
    }
}

impl PartialOrd for ShortKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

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
    used: AtomicU16,
}

impl<V> Entry<V> {
    fn can_drop(&self, applied: u64) -> bool {
        !self.dirty && !self.unapplied && self.epoch <= applied
    }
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
/// It only knows what is in memory. Whoever needs something else first says so, with [`want`](Self::want) for the keys of
/// records, or waits for it in the middle of a function (`Cx::load`).
///
/// Slots are valid until the end of the slice. Values borrowed from a map have their own owners.
pub struct Cache<V, C = ()> {
    codec: std::marker::PhantomData<fn() -> C>,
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
    /// Nothing lives up to and including this key. Unlike a loaded range, it needs no resident entries.
    pub(crate) drained: Option<Bytes>,
    /// A drain cannot trust an old piece after another handle has written to the map.
    pub(crate) writes: u64,
    /// The entries by key, once somebody has asked for a range.
    order: OnceLock<BTreeMap<ShortKey, u32>>,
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
}

/// What has to be loaded before anybody can go on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Needed {
    pub range: KeyRange,
    /// So many entries are enough for now.
    pub limit: usize,
}

impl<V: Value<C>, C: 'static> Default for Cache<V, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: Value<C>, C: 'static> Cache<V, C> {
    pub fn new() -> Self {
        Cache {
            codec: std::marker::PhantomData,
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
            drained: None,
            writes: 0,
            order: OnceLock::new(),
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
            entries[i as usize].used.store(self.now, Relaxed);
            return Slot(i);
        }
        self.add(hash, key)
    }

    #[inline(never)]
    fn add(&mut self, hash: u32, key: &[u8]) -> Slot {
        let entry = Entry {
            key: ShortKey::new(key),
            value: None,
            epoch: 0,
            dirty: false,
            unsent: false,
            unapplied: false,
            free: false,
            used: AtomicU16::new(self.now),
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
            order.insert(ShortKey::new(key), i);
        }
        self.wanted.push(i);
        Slot(i)
    }

    /// Sets a value without looking at the old one, so the key does not have to be loaded.
    pub fn put(&mut self, key: &[u8], value: Option<V>) {
        *self.for_put(key) = value;
    }

    /// Map writes, including those that change the existing allocation in place.
    pub(crate) fn for_put(&mut self, key: &[u8]) -> &mut Option<V> {
        self.writes = self
            .writes
            .checked_add(1)
            .expect("less than 2^64 writes per task");
        if self.drained.as_deref().is_some_and(|last| key <= last) {
            self.drained = None;
        }
        let slot = self.place(key);
        self.get_mut(slot)
    }

    /// The place of a key that nobody has to load.
    pub(crate) fn place(&mut self, key: &[u8]) -> Slot {
        let wanted = self.wanted.len();
        let slot = self.want(key);
        self.wanted.truncate(wanted);
        slot
    }

    /// Whether it is certain which value the key has, or that it has none. Whoever asks is about to use it.
    fn knows(&self, key: &[u8]) -> bool {
        if let Some(i) = self.position(key) {
            self.entries[i as usize].used.store(self.now, Relaxed);
            return true;
        }
        self.complete || self.known_from(key).is_some()
    }

    /// The value of a key, or that it has none. `None` if that is not known.
    pub(crate) fn look(&self, key: &[u8]) -> Option<Option<&V>> {
        if let Some(i) = self.position(key) {
            let e = &self.entries[i as usize];
            e.used.store(self.now, Relaxed);
            return Some(e.value.as_ref());
        }
        (self.complete || self.known_from(key).is_some()).then_some(None)
    }

    pub(crate) fn position(&self, key: &[u8]) -> Option<u32> {
        let is_it = |i: u32| *self.entries[i as usize].key == *key;
        self.index.find(self.hash(key), is_it)
    }

    /// Looks up a key without loading it.
    pub(crate) fn find(&self, key: &[u8]) -> Option<&V> {
        self.entries[self.position(key)? as usize].value.as_ref()
    }

    pub(crate) fn value(&self, slot: Slot) -> Option<&V> {
        self.entries[slot.0 as usize].value.as_ref()
    }

    /// Whether it has changed since the last checkpoint.
    pub(crate) fn is_dirty(&self, slot: Slot) -> bool {
        self.entries[slot.0 as usize].dirty
    }

    /// The entries of a range, in the order of their keys, if all of them are in memory.
    pub(crate) fn range(
        &self,
        range: &KeyRange,
    ) -> Result<impl Iterator<Item = (&[u8], &V)>, Needed> {
        let KeyRange { from, to } = range;
        if let Some(end) = self.known_to(from)
            && to.as_ref().is_none_or(|to| end < to)
        {
            return Err(Needed {
                range: KeyRange {
                    from: end,
                    to: to.clone(),
                },
                limit: usize::MAX,
            });
        }
        Ok(self.entries_of(from, to.as_deref()))
    }

    /// What is in memory of a range.
    fn places_of<'a>(
        &'a self,
        from: &[u8],
        to: Option<&[u8]>,
    ) -> impl DoubleEndedIterator<Item = (&'a [u8], Slot)> + use<'a, V, C> {
        let order = self.order.get_or_init(|| {
            let used = self.entries.iter().enumerate().filter(|(_, e)| !e.free);
            used.map(|(i, e)| (e.key.clone(), i as u32)).collect()
        });
        // `BTreeMap::range` panics if the end is before the start.
        let empty = to.is_some_and(|to| to <= from);
        let to = to.map_or(Bound::Unbounded, Bound::Excluded);
        let entries = (!empty).then(|| order.range::<[u8], _>((Bound::Included(from), to)));
        let exists = |i: &u32| self.entries[*i as usize].value.is_some();
        (entries.into_iter().flatten())
            .filter(move |(_, i)| exists(i))
            .map(|(k, i)| (&k[..], Slot(*i)))
    }

    /// The same with their values.
    pub(crate) fn entries_of<'a>(
        &'a self,
        from: &[u8],
        to: Option<&[u8]>,
    ) -> impl DoubleEndedIterator<Item = (&'a [u8], &'a V)> + use<'a, V, C> {
        let all = self.places_of(from, to);
        all.map(|(k, slot)| (k, self.value(slot).expect("only those that exist")))
    }

    /// Up to `n` live keys, or the next piece to load. Deleted keys can make several pieces necessary.
    pub(crate) fn first_keys(
        &self,
        from: &[u8],
        to: &[u8],
        n: usize,
    ) -> Result<Vec<Bytes>, Needed> {
        let known = self.known_to(from);
        let all = known.as_ref().is_none_or(|end| end >= to);
        let upto = match &known {
            Some(end) if !all => end,
            _ => to,
        };
        let keys = self.entries_of(from, Some(upto)).take(n);
        let keys: Vec<_> = keys.map(|(k, _)| Bytes::copy_from_slice(k)).collect();
        if all || keys.len() == n {
            return Ok(keys);
        }
        Err(Needed {
            range: KeyRange {
                from: Bytes::copy_from_slice(upto),
                to: Some(Bytes::copy_from_slice(to)),
            },
            limit: n - keys.len(),
        })
    }

    /// The end of what is known from there on, over several pieces that were loaded one after the other. `None` is the end
    /// of the store.
    pub(crate) fn known_to(&self, from: &[u8]) -> Option<Bytes> {
        if self.complete {
            return None;
        }
        let mut end = Bytes::copy_from_slice(from);
        while let Some(next) = self.known_from(&end) {
            end = next.clone()?;
        }
        Some(end)
    }

    /// The start of what is known up to there. It is `to` itself if nothing is.
    pub(crate) fn known_before(&self, to: Option<&[u8]>) -> Option<Bytes> {
        if self.complete {
            return Some(Bytes::new());
        }
        let mut start = to.map(Bytes::copy_from_slice);
        loop {
            let before = match &start {
                Some(start) => (Bound::Unbounded, Bound::Excluded(&start[..])),
                None => (Bound::Unbounded, Bound::Unbounded),
            };
            let piece = self.known.range::<[u8], _>(before).next_back();
            let reaches = |end: &Option<Bytes>| end.is_none() || start.is_some() && *end >= start;
            match piece {
                Some((from, end)) if reaches(end) => start = Some(from.clone()),
                _ => return start,
            }
        }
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

    /// Where the piece ends in which this key is, if there is one of which everything is in memory.
    fn known_from(&self, key: &[u8]) -> Option<&Option<Bytes>> {
        let upto = (Bound::Unbounded, Bound::Included(key));
        let (_, end) = self.known.range::<[u8], _>(upto).next_back()?;
        end.as_ref().is_none_or(|end| key < &end[..]).then_some(end)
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
        (e.free, e.value, e.key) = (true, None, ShortKey::new(&[]));
        self.free.push(i);
    }

    #[cfg(test)]
    fn get(&self, slot: Slot) -> Option<&V> {
        self.entries[slot.0 as usize].value.as_ref()
    }

    /// Access for changing the value. Setting it to `None` deletes the key.
    #[inline]
    pub fn get_mut(&mut self, slot: Slot) -> &mut Option<V> {
        self.mark(slot);
        &mut self.entries[slot.0 as usize].value
    }

    /// Takes the value out, to put it back with `restore`.
    #[inline]
    pub(crate) fn take(&mut self, slot: Slot) -> Option<V> {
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

/// What the runtime needs from a store, whatever its value type is.
///
/// Several functions of a task can use it, one after the other. So nobody holds it while a function waits.
pub trait StateStore: Any + Send + Sync {
    /// Makes sure that the key is loaded before processing starts.
    fn want(&self, key: &[u8]) -> Slot;
    /// The same for many of them, which is faster.
    fn want_all(&self, keys: &[&[u8]], slots: &mut Vec<Slot>);
    /// It is needed in a moment.
    #[doc(hidden)]
    fn soon(&self, slot: Slot);
    /// The place of a key that is in memory, or that nobody has to load.
    fn place(&self, key: &[u8]) -> Slot;
    /// Whether it is certain which value the key has, or that it has none.
    fn knows(&self, key: &[u8]) -> bool;
    #[doc(hidden)]
    fn dirty(&self) -> bool;
    /// Number of map writes in this task, independent of checkpoints.
    #[doc(hidden)]
    fn writes(&self) -> u64;
    /// From here on, remember what has changed since `sent`.
    #[doc(hidden)]
    fn track(&self);
    #[doc(hidden)]
    fn unsent(&self) -> bool;
    #[doc(hidden)]
    fn sent(&self);
    /// From here on, changes come from this record.
    #[doc(hidden)]
    fn changes_come_from(&self, by: Option<&SpanContext>);
    /// Set the time and reclaim drained entries. `applied` is `None` during the initial scan (S-5).
    fn before_slice(&self, tick: u16, applied: Option<u64>);
    /// How many bytes it has in memory, about.
    fn held(&self) -> u64;
    /// How much of it was changed since the last checkpoint.
    fn unsaved(&self) -> u64;
    /// Some entries that are chosen at random.
    fn sample(&self, random: &mut fastrand::Rng, samples: &mut Vec<Sample>);
    /// Keys that have to be loaded, and forgets them.
    fn take_wanted(&self) -> Vec<(Slot, Bytes)>;
    fn loaded(&self, slot: Slot, value: Option<&[u8]>) -> Result<()>;
    /// Adds entries from the database, which can be old ones. What is in memory already is newer, and stays.
    fn preload(&self, entries: &[(&[u8], &[u8])]) -> Result<()>;
    /// Adds everything that changed since the last checkpoint.
    fn collect_changes(&self, epoch: u64, store: u8, changes: &mut Changes);
    /// Adds everything that changed since the last call of this method. Only right after
    /// `collect_changes`, so that nothing is in there that is not part of a checkpoint.
    fn collect_unapplied(&self, store: u8, changes: &mut Changes);
    /// Drops entries that were not used for so many ticks, except those that changed after the checkpoint `applied`: the
    /// database does not have them yet. Looks at `most` of them, and goes on there the next time. `more` gets the bytes
    /// of each one that is gone, and says whether to go on. Returns whether something is only in the database now.
    fn drop_old(
        &self,
        applied: u64,
        age: u16,
        most: usize,
        more: &mut dyn FnMut(u64) -> bool,
    ) -> bool;
    /// Gives back memory of entries that are gone, if there is enough of it.
    fn shrink(&self);
    /// Whether everything in the database is in memory too.
    fn set_complete(&self, complete: bool);
    /// Adds an entry from the database, or that there is none. What is in memory already is newer, and stays.
    fn add_loaded(&self, key: &[u8], value: Option<&[u8]>) -> Result<()>;
    /// All entries of the range are in memory now.
    fn loaded_range(&self, range: KeyRange);
    fn len(&self) -> usize;
}

impl<V: Value<C>, C: 'static> StateStore for AtomicRefCell<Cache<V, C>> {
    #[inline]
    fn want(&self, key: &[u8]) -> Slot {
        self.borrow_mut().want(key)
    }

    fn want_all(&self, keys: &[&[u8]], slots: &mut Vec<Slot>) {
        self.borrow_mut().want_all(keys, slots);
    }

    #[inline]
    fn soon(&self, slot: Slot) {
        entry_soon(&self.borrow().entries[slot.0 as usize]);
    }

    fn place(&self, key: &[u8]) -> Slot {
        self.borrow_mut().place(key)
    }

    fn knows(&self, key: &[u8]) -> bool {
        self.borrow().knows(key)
    }

    fn writes(&self) -> u64 {
        self.borrow().writes
    }

    fn dirty(&self) -> bool {
        !self.borrow().dirty.is_empty()
    }

    fn track(&self) {
        self.borrow_mut().track = true;
    }

    fn unsent(&self) -> bool {
        !self.borrow().unsent.is_empty()
    }

    fn sent(&self) {
        self.borrow_mut().sent();
    }

    fn changes_come_from(&self, by: Option<&SpanContext>) {
        self.borrow_mut().changes_come_from(by);
    }

    fn before_slice(&self, tick: u16, applied: Option<u64>) {
        let mut cache = self.borrow_mut();
        cache.now = tick;
        if let Some(applied) = applied {
            cache.reclaim_drained(applied);
        }
    }

    fn held(&self) -> u64 {
        self.borrow().held()
    }

    fn unsaved(&self) -> u64 {
        self.borrow().unsaved()
    }

    fn sample(&self, random: &mut fastrand::Rng, samples: &mut Vec<Sample>) {
        self.borrow_mut().sample(random, samples);
    }

    fn take_wanted(&self) -> Vec<(Slot, Bytes)> {
        self.borrow_mut().take_wanted()
    }

    fn loaded(&self, slot: Slot, value: Option<&[u8]>) -> Result<()> {
        self.borrow_mut().loaded(slot, value)
    }

    fn preload(&self, entries: &[(&[u8], &[u8])]) -> Result<()> {
        self.borrow_mut().preload(entries)
    }

    fn collect_changes(&self, epoch: u64, store: u8, changes: &mut Changes) {
        self.borrow_mut().collect_changes(epoch, store, changes);
    }

    fn collect_unapplied(&self, store: u8, changes: &mut Changes) {
        self.borrow_mut().collect_unapplied(store, changes);
    }

    fn drop_old(
        &self,
        applied: u64,
        age: u16,
        most: usize,
        more: &mut dyn FnMut(u64) -> bool,
    ) -> bool {
        self.borrow_mut().drop_old(applied, age, most, more)
    }

    fn shrink(&self) {
        self.borrow_mut().shrink();
    }

    fn set_complete(&self, complete: bool) {
        self.borrow_mut().complete = complete;
    }

    fn add_loaded(&self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        self.borrow_mut().add_loaded(key, value)
    }

    fn loaded_range(&self, range: KeyRange) {
        self.borrow_mut().loaded_range(range);
    }

    fn len(&self) -> usize {
        self.borrow().len()
    }
}

impl<V: Value<C>, C: 'static> Cache<V, C> {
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
            if let Some(value) = &e.value {
                elsewhere += value.heap_bytes(&mut buf);
            }
            let age = self.now.wrapping_sub(e.used.load(Relaxed));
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

    /// The first remaining key is where the next slice resumes. No live entry leaves, so known ranges stay valid.
    fn reclaim_drained(&mut self, applied: u64) {
        if !self.wanted.is_empty() {
            return;
        }
        for _ in 0..SEGMENT {
            let Some(last) = self.drained.as_deref() else {
                break;
            };
            let Some((key, &i)) = self.order.get().and_then(BTreeMap::first_key_value) else {
                break;
            };
            if &key[..] > last {
                break;
            }
            let e = &self.entries[i as usize];
            if e.value.is_some() || !e.can_drop(applied) {
                break;
            }
            self.remove(i);
        }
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
            let not_used = self.now.wrapping_sub(e.used.load(Relaxed));
            if not_used > OLDEST {
                // Otherwise it would look new again after another hour.
                e.used.store(self.now.wrapping_sub(OLDEST), Relaxed);
            }
            if not_used < age || !e.can_drop(applied) {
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
        let quiet = lists.iter().all(|l| l.is_empty());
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
                key: ShortKey::new(&[]),
                value: None,
                epoch: 0,
                dirty: false,
                unsent: false,
                unapplied: false,
                free: true,
                used: AtomicU16::new(0),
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

    #[cfg(test)]
    fn set_complete(&mut self, complete: bool) {
        self.complete = complete;
    }

    fn add_loaded(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        if self.position(key).is_none() {
            let slot = self.place(key);
            self.loaded(slot, value)?;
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
        fn at(&mut self, tick: u16) {
            self.now = tick;
        }

        fn drop_all(&mut self, applied: u64, age: u16, down_to: u64) -> bool {
            let mut left = self.held().saturating_sub(down_to);
            self.drop_old(applied, age, usize::MAX, &mut |bytes| {
                left = left.saturating_sub(bytes);
                left > 0
            })
        }
    }

    /// An interval join needs the whole range, but a load stops after a MiB (F-3).
    #[test]
    fn a_whole_range_can_take_several_loads() {
        for to in [Some(Bytes::from_static(b"z")), None] {
            let mut store = Cache::<Vec<u8>>::new();
            store.set_complete(false);
            let all = KeyRange {
                from: Bytes::from_static(b"a"),
                to,
            };
            let mut from = all.from.clone();
            for &key in b"bc" {
                let mut piece = store.range(&all).err().unwrap().range;
                assert_eq!(piece.from, from);
                assert_eq!(piece.to, all.to);
                store.add_loaded(&[key], Some(&vec![key; 1 << 20])).unwrap();
                from = vec![key, 0].into();
                piece.to = Some(from.clone());
                store.loaded_range(piece);
            }
            let last = store.range(&all).err().unwrap().range;
            assert_eq!(last.from, from);
            assert_eq!(last.to, all.to);
            store.loaded_range(last);
            let got: Vec<_> = store.range(&all).unwrap().map(|(_, v)| v[0]).collect();
            assert_eq!(got, b"bc");
        }
    }

    #[test]
    fn protobuf_checkpoints_cross_runtimes() {
        fn restore<V: Value<C>, C: 'static, W: Value<D>, D: 'static>(value: V) -> W {
            let mut before = Cache::new();
            before.put(b"key", Some(value));
            let mut changes = Changes::default();
            before.collect_changes(1, 3, &mut changes);
            let changes = changes.freeze();
            assert_eq!(changes.len(), 1);
            let (key, bytes) = changes.iter().next().unwrap();
            assert_eq!(&key[..], b"\x03key");
            let mut after = Cache::new();
            after.add_loaded(&key[1..], bytes.as_deref()).unwrap();
            let slot = after.want(b"key");
            after.get_mut(slot).take().unwrap()
        }
        let time = prost_types::Timestamp {
            seconds: -5,
            nanos: 42,
        };
        let other: buffa_types::Timestamp = restore(time);
        assert_eq!((other.seconds, other.nanos), (-5, 42));
        let back: prost_types::Timestamp = restore(other);
        assert_eq!(back, time);
    }

    #[test]
    fn short_keys_stay_in_the_entry() {
        let mut cache = Cache::<u64>::new();
        let key = [0x80; 128];
        for n in (0..=key.len()).rev() {
            let k = &key[..n];
            cache.put(k, Some(n as u64));
            let i = cache.position(k).unwrap();
            let stored = &cache.entries[i as usize].key;
            assert_eq!(&**stored, k);
            #[cfg(target_pointer_width = "64")]
            {
                assert!(size_of_val(stored) <= 24);
                assert_eq!(stored.spilled(), n > 22, "{n} bytes");
            }
        }
        cache.put(&[0x01; 23], Some(999));
        let mut ordered = cache.entries_of(&[0x01], None);
        assert_eq!(ordered.next(), Some((&[0x01; 23][..], &999)));
        assert_eq!(ordered.count(), 128);
        for (n, (k, v)) in cache.entries_of(&[0x80], None).enumerate() {
            let n = n + 1;
            assert_eq!(k, &key[..n]);
            assert_eq!(*v, n as u64);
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
                for _ in 0..random.usize(..30) {
                    step(&mut s, &db, &mut model, &mut random);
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

    /// Loads what is needed from the database.
    fn load(s: &mut Cache<u64>, db: &BTreeMap<Vec<u8>, u64>, needed: Needed) {
        let Needed { mut range, limit } = needed;
        let inside = |k: &[u8]| range.to.as_ref().is_none_or(|to| *k < to[..]);
        let entries = db.range(range.from.to_vec()..);
        let entries: Vec<_> = (entries.take_while(|(k, _)| inside(k)))
            .take(limit)
            .collect();
        for (k, v) in &entries {
            s.add_loaded(k, Some(&v.to_be_bytes())).unwrap();
        }
        if entries.len() == limit
            && let Some((last, _)) = entries.last()
        {
            range.to = Some([&last[..], &[0]].concat().into());
        }
        s.loaded_range(range);
    }

    /// Something that a function can do, and the same with a plain map.
    fn step(
        s: &mut Cache<u64>,
        db: &BTreeMap<Vec<u8>, u64>,
        model: &mut BTreeMap<Vec<u8>, u64>,
        random: &mut fastrand::Rng,
    ) {
        let key = vec![random.u8(..32)];
        let to = vec![random.u8(..32)];
        match random.u8(..6) {
            0 => {
                if !s.knows(&key) {
                    let value = db.get(&key).map(|v| v.to_be_bytes());
                    s.add_loaded(&key, value.as_ref().map(|v| &v[..])).unwrap();
                }
                assert_eq!(s.find(&key), model.get(&key));
            }
            1 => {
                s.put(&key, None);
                model.remove(&key);
            }
            2 => {
                let to = random.bool().then_some(to);
                let range = KeyRange {
                    from: key.clone().into(),
                    to: to.clone().map(Into::into),
                };
                let got: Vec<_> = loop {
                    let got = s.range(&range);
                    let got = got.map(|got| got.map(|(k, v)| (k.to_vec(), *v)).collect());
                    match got {
                        Ok(got) => break got,
                        Err(needed) => load(s, db, needed),
                    }
                };
                let inside = |k: &Vec<u8>| *k >= key && to.as_ref().is_none_or(|t| k < t);
                let want = model.clone().into_iter().filter(|(k, _)| inside(k));
                assert_eq!(got, want.collect::<Vec<_>>());
            }
            3 => {
                let n = random.usize(1..6);
                let got = loop {
                    match s.first_keys(&key, &to, n) {
                        Ok(got) => break got,
                        Err(needed) => load(s, db, needed),
                    }
                };
                let want = model.keys().filter(|k| **k >= key && **k < to).take(n);
                assert!(got.iter().map(|k| &k[..]).eq(want.map(|k| &k[..])));
            }
            _ => {
                let value = random.u64(..100);
                s.put(&key, Some(value));
                model.insert(key, value);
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
    fn reclaims_only_applied_deletions() {
        let mut s = Cache::<u64>::new();
        s.set_complete(false);
        s.loaded_range(KeyRange {
            from: Bytes::new(),
            to: Some(Bytes::from_static(b"c")),
        });
        s.put(b"a", None);
        s.put(b"b", None);
        s.drained = Some(Bytes::from_static(b"a"));
        assert_eq!(s.entries_of(&[], None).count(), 0);
        s.reclaim_drained(0); // dirty
        assert_eq!(changed(&mut s, 1), 2);
        s.reclaim_drained(1); // still on the list of changes to apply
        assert_eq!(unapplied(&mut s), 2);
        s.reclaim_drained(0); // the write is in flight
        assert_eq!(s.len(), 2);

        // Even after the write succeeds, the scan can still bring back the old value.
        let cache = AtomicRefCell::new(s);
        cache.before_slice(1, None);
        cache.preload(&[(b"a", &7u64.to_be_bytes())]).unwrap();
        assert_eq!(cache.borrow().look(b"a"), Some(None));
        let mut s = cache.borrow_mut();
        let waiting = s.want(b"z");
        s.reclaim_drained(1);
        assert_eq!(s.len(), 3);
        assert_eq!(s.take_wanted()[0].0, waiting);
        s.loaded(waiting, None).unwrap();
        s.reclaim_drained(1);
        assert_eq!(s.len(), 2);
        assert_eq!(s.position(b"a"), None);
        assert_eq!(s.look(b"a"), Some(None)); // still a known range
        assert_eq!(s.drained.as_deref(), Some(&b"a"[..]));
        // A write into the prefix reuses the slot and must be visible again.
        s.put(b"a", Some(9));
        assert_eq!(s.entries.len(), 3);
        assert_eq!(s.drained, None);
        assert_eq!(s.entries_of(&[], None).next(), Some((&b"a"[..], &9)));
    }

    #[test]
    fn reclaims_one_segment_at_a_time() {
        let mut s = Cache::<u64>::new();
        let end = SEGMENT as u64;
        for i in 0..=end {
            s.put(&i.to_be_bytes(), None);
        }
        s.put(&(end + 1).to_be_bytes(), Some(42));
        s.drained = Some(Bytes::copy_from_slice(&end.to_be_bytes()));
        assert_eq!(s.entries_of(&[], None).count(), 1);
        changed(&mut s, 1);
        unapplied(&mut s);
        s.reclaim_drained(1);
        assert_eq!(s.len(), 2);
        s.shrink();
        s.reclaim_drained(1);
        assert_eq!(s.len(), 1);
        assert!(s.complete);
        assert_eq!(s.order.get().unwrap().len(), 1);
        assert_eq!(s.find(&(end + 1).to_be_bytes()), Some(&42));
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
        };
        assert_eq!(s.range(&all).unwrap().count(), n as usize);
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
        assert_eq!(s.range(&all).unwrap().count(), s.len());
    }
}
