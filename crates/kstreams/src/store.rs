//! Typed state, held in memory and written to the task's database at each checkpoint.

use bytes::{BufMut, Bytes, BytesMut};
use indexmap::IndexMap;

use crate::Result;
use crate::state::Changes;

/// Position of a key in a [`Store`]. Valid until the end of the current batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot(usize);

struct Entry<V> {
    value: Option<V>,
    /// Checkpoint that contains the last change.
    epoch: u64,
    dirty: bool,
    /// Used since the eviction last came by.
    used: bool,
}

/// A key-value store. `None` stands for a key that does not exist.
///
/// Reading from object storage is asynchronous and processing is not. So a processor first says which
/// keys it needs with [`want`](Self::want), and finds them loaded when it processes the records.
pub struct Store<V> {
    name: String,
    entries: IndexMap<Box<[u8]>, Entry<V>, foldhash::fast::RandomState>,
    wanted: Vec<usize>,
    dirty: Vec<usize>,
    /// Entries to keep in memory after a checkpoint.
    capacity: usize,
    hand: usize,
}

impl<V: prost::Message + Default> Store<V> {
    pub fn new(name: &str) -> Self {
        Store {
            name: name.to_string(),
            entries: IndexMap::default(),
            wanted: Vec::new(),
            dirty: Vec::new(),
            capacity: usize::MAX,
            hand: 0,
        }
    }

    /// Makes sure that the key is loaded before processing starts.
    #[inline]
    pub fn want(&mut self, key: &[u8]) -> Slot {
        if let Some((i, _, e)) = self.entries.get_full_mut(key) {
            e.used = true;
            return Slot(i);
        }
        let entry = Entry {
            value: None,
            epoch: 0,
            dirty: false,
            used: true,
        };
        let (i, _) = self.entries.insert_full(key.into(), entry);
        self.wanted.push(i);
        Slot(i)
    }

    #[inline]
    pub fn get(&self, slot: Slot) -> Option<&V> {
        self.entries[slot.0].value.as_ref()
    }

    /// Access for changing the value. Setting it to `None` deletes the key.
    #[inline]
    pub fn get_mut(&mut self, slot: Slot) -> &mut Option<V> {
        let e = &mut self.entries[slot.0];
        if !e.dirty {
            e.dirty = true;
            self.dirty.push(slot.0);
        }
        &mut e.value
    }

    /// Everything that changed since the last checkpoint.
    pub fn changed(&self) -> impl Iterator<Item = (&[u8], Option<&V>)> {
        self.dirty.iter().map(|i| {
            let (k, e) = self
                .entries
                .get_index(*i)
                .expect("dirty entries are not evicted");
            (&**k, e.value.as_ref())
        })
    }
}

/// What the runtime needs from a store, whatever its value type is.
pub trait StateStore: Send {
    fn name(&self) -> &str;
    fn set_capacity(&mut self, entries: usize);
    /// Keys that have to be loaded, and forgets them.
    fn take_wanted(&mut self) -> Vec<(Slot, Bytes)>;
    fn loaded(&mut self, slot: Slot, value: Option<&[u8]>) -> Result<()>;
    /// Adds everything that changed to the checkpoint `epoch`.
    fn collect_changes(&mut self, epoch: u64, store: u8, changes: &mut Changes);
    /// Drops entries above the capacity, except those that changed after the checkpoint `applied`:
    /// the database does not have them yet. Returns whether it dropped anything.
    fn evict(&mut self, applied: u64) -> bool;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<V: prost::Message + Default> StateStore for Store<V> {
    fn name(&self) -> &str {
        &self.name
    }

    fn set_capacity(&mut self, entries: usize) {
        self.capacity = entries;
    }

    fn take_wanted(&mut self) -> Vec<(Slot, Bytes)> {
        let wanted = std::mem::take(&mut self.wanted);
        let key = |i| Bytes::copy_from_slice(self.entries.get_index(i).expect("just inserted").0);
        wanted.into_iter().map(|i| (Slot(i), key(i))).collect()
    }

    fn loaded(&mut self, slot: Slot, value: Option<&[u8]>) -> Result<()> {
        self.entries[slot.0].value = value.map(V::decode).transpose()?;
        Ok(())
    }

    fn collect_changes(&mut self, epoch: u64, store: u8, changes: &mut Changes) {
        for i in self.dirty.drain(..) {
            let (key, e) = self
                .entries
                .get_index_mut(i)
                .expect("dirty entries are not evicted");
            e.dirty = false;
            e.epoch = epoch;
            changes.push(store, key, e.value.as_ref());
        }
    }

    fn evict(&mut self, applied: u64) -> bool {
        // Eviction moves entries, which would invalidate the positions in `dirty`.
        if !self.dirty.is_empty() || !self.wanted.is_empty() {
            return false;
        }
        let before = self.entries.len();
        // Two rounds: the first one may only clear the `used` marks.
        let mut looks = 2 * before;
        while self.entries.len() > self.capacity && looks > 0 {
            looks -= 1;
            if self.hand >= self.entries.len() {
                self.hand = 0;
            }
            let (_, e) = self.entries.get_index_mut(self.hand).expect("in range");
            if e.epoch > applied || std::mem::take(&mut e.used) {
                self.hand += 1;
            } else {
                self.entries.swap_remove_index(self.hand);
            }
        }
        self.entries.len() < before
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Appends the encoded message.
pub(crate) fn encode(buf: &mut BytesMut, value: &impl prost::Message) {
    buf.reserve(value.encoded_len());
    value
        .encode(&mut buf.limit(usize::MAX))
        .expect("the buffer grows");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn changed(s: &mut Store<u64>, epoch: u64) -> usize {
        let mut c = Changes::default();
        s.collect_changes(epoch, 1, &mut c);
        c.len()
    }

    #[test]
    fn loads_each_key_once_and_tracks_changes() {
        let mut s = Store::<u64>::new("s");
        let a = s.want(b"a");
        let b = s.want(b"b");
        assert_eq!(s.want(b"a"), a);
        assert_eq!(s.take_wanted().len(), 2);
        s.loaded(a, Some(&prost::Message::encode_to_vec(&7u64)))
            .unwrap();
        s.loaded(b, None).unwrap();
        assert_eq!((s.get(a), s.get(b)), (Some(&7), None));
        *s.get_mut(a) = Some(8);
        *s.get_mut(a) = Some(9);
        assert_eq!(s.changed().collect::<Vec<_>>(), [(&b"a"[..], Some(&9))]);
        assert_eq!((changed(&mut s, 1), changed(&mut s, 2)), (1, 0));
    }

    #[test]
    fn keeps_entries_that_the_database_does_not_have() {
        let mut s = Store::<u64>::new("s");
        s.set_capacity(2);
        for i in 0..10u8 {
            let slot = s.want(&[i]);
            *s.get_mut(slot) = Some(u64::from(i));
            s.take_wanted();
            changed(&mut s, 1 + u64::from(i / 5));
        }
        assert!(!s.evict(0));
        assert!(s.evict(1)); // checkpoint 2 has not been applied
        assert_eq!(s.len(), 5);
        assert!((5..10u8).all(|i| s.entries.contains_key(&[i][..])));
        assert!(s.evict(2));
        assert_eq!(s.len(), 2);
    }
}
