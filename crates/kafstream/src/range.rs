//! Ranges of a [`Map`](crate::Map) that are loaded in pieces (F-3 in `docs/spec`).

use std::collections::VecDeque;
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::Arc;

use bytes::Bytes;
use slatedb::IterationOrder;

use crate::graph::{Handle, load_range};
use crate::processor::Shared;
use crate::store::{KeyRange, Needed};
use crate::{Key, Result, Value};

/// Tests have only a few entries.
const SMALL: bool = cfg!(any(test, feature = "simulation"));
/// How many entries a piece has: few at first, because most ranges are short.
const FIRST: usize = if SMALL { 2 } else { 32 };
const MOST: usize = if SMALL { 5 } else { 1024 };
/// So many entries of a range stay in memory, because they may be needed again. If there are more, they are forgotten as soon
/// as the function has seen them.
const KEEP: usize = if SMALL { 6 } else { 1000 };

/// A value in a range. Use it like a reference.
#[derive(Debug)]
pub struct Ref<'a, V>(Found<V>, PhantomData<&'a V>);

impl<V> Deref for Ref<'_, V> {
    type Target = V;

    fn deref(&self) -> &V {
        match &self.0 {
            Found::InMemory(value) => value,
            Found::Loaded(value) => value,
        }
    }
}

#[derive(Debug)]
enum Found<V> {
    InMemory(Arc<V>),
    /// It is only here.
    Loaded(V),
}

type Piece<V> = VecDeque<(Bytes, Found<V>)>;

/// What is left of a range.
struct Walk<V> {
    store: Handle<Shared<V>>,
    left: KeyRange,
    step: usize,
    loaded: usize,
    /// What was found at both ends, and not given out yet.
    front: Piece<V>,
    back: Piece<V>,
}

impl<V: Value> Walk<V> {
    fn new(store: Handle<Shared<V>>, left: KeyRange) -> Self {
        Walk {
            store,
            left,
            step: FIRST,
            loaded: 0,
            front: VecDeque::new(),
            back: VecDeque::new(),
        }
    }

    async fn next(&mut self) -> Option<(Bytes, Found<V>)> {
        if self.front.is_empty() {
            self.front = self.piece(IterationOrder::Ascending).await;
        }
        self.front.pop_front().or_else(|| self.back.pop_front())
    }

    async fn next_back(&mut self) -> Option<(Bytes, Found<V>)> {
        if self.back.is_empty() {
            self.back = self.piece(IterationOrder::Descending).await;
        }
        self.back.pop_back().or_else(|| self.front.pop_back())
    }

    /// The next entries from one end, in the order of their keys. Only empty if there are no others.
    async fn piece(&mut self, order: IterationOrder) -> Piece<V> {
        loop {
            let KeyRange { from, to } = &self.left;
            if to.as_ref().is_some_and(|to| to <= from) {
                return Piece::new();
            }
            let piece = match self.known(order) {
                Some(known) => self.in_memory(known, order),
                None => self.load_piece(order).await,
            };
            self.step = next_step(self.step);
            if !piece.is_empty() {
                return piece;
            }
        }
    }

    /// The part at that end of which everything is in memory, if there is one.
    fn known(&self, order: IterationOrder) -> Option<KeyRange> {
        let cache = self.store.cache.borrow();
        let KeyRange { from, to } = self.left.clone();
        match order {
            IterationOrder::Ascending => match cache.known_to(&from) {
                None => Some(KeyRange { from, to }),
                Some(end) if end == from => None,
                Some(end) => {
                    let to = Some(to.map_or(end.clone(), |to| to.min(end)));
                    Some(KeyRange { from, to })
                }
            },
            IterationOrder::Descending => {
                let start = cache.known_before(to.as_deref());
                if start == to {
                    return None;
                }
                let from = start.map_or(from.clone(), |start| start.max(from));
                Some(KeyRange { from, to })
            }
        }
    }

    /// Takes the part off that end.
    fn done(&mut self, part: KeyRange, order: IterationOrder) {
        match order {
            // At the end of the store, nothing is left.
            IterationOrder::Ascending => {
                let left = part.to.unwrap_or_else(|| self.left.from.clone());
                if self.left.to.is_none() && left == self.left.from {
                    self.left.to = Some(left.clone());
                }
                self.left.from = left;
            }
            IterationOrder::Descending => self.left.to = Some(part.from),
        }
    }

    fn in_memory(&mut self, mut known: KeyRange, order: IterationOrder) -> Piece<V> {
        let cache = self.store.cache.borrow();
        let entries = cache.entries_of(&known.from, known.to.as_deref());
        let found = |(key, value): (&[u8], &Shared<V>)| {
            (
                Bytes::copy_from_slice(key),
                Found::InMemory(value.0.clone()),
            )
        };
        let mut piece = Piece::new();
        match order {
            IterationOrder::Ascending => {
                piece.extend(entries.take(self.step).map(found));
                if piece.len() == self.step {
                    known.to = piece.back().map(|(key, _)| after(key));
                }
            }
            IterationOrder::Descending => {
                let last = entries.rev().take(self.step);
                last.for_each(|e| piece.push_front(found(e)));
                if piece.len() == self.step {
                    known.from = piece[0].0.clone();
                }
            }
        }
        drop(cache);
        self.done(known, order);
        piece
    }

    async fn load_piece(&mut self, order: IterationOrder) -> Piece<V> {
        let Handle { cache, loader } = &self.store;
        let mut needed = Needed {
            range: self.left.clone(),
            limit: self.step,
        };
        if self.loaded < KEEP {
            needed.limit = self.step.min(KEEP - self.loaded);
            self.loaded += needed.limit;
            // Now it is known.
            load_range(&**cache, loader, needed, order).await;
            return Piece::new();
        }
        let from = loader.as_ref().expect("everything is in memory");
        let (entries, mut part) = from.wait(from.piece(needed, order)).await;
        let piece = match self.merge(entries, &part, order) {
            Ok(piece) => piece,
            Err(e) => self.store.fail(e).await,
        };
        if piece.len() == self.step {
            match order {
                IterationOrder::Ascending => part.to = piece.back().map(|(key, _)| after(key)),
                IterationOrder::Descending => part.from = piece[0].0.clone(),
            }
        }
        self.done(part, order);
        piece
    }

    /// The disk limit alone does not bound the number of newer entries in the same interval.
    fn merge(
        &self,
        entries: Vec<(Bytes, Bytes)>,
        part: &KeyRange,
        order: IterationOrder,
    ) -> Result<Piece<V>> {
        let cache = self.store.cache.borrow();
        let mut memory = cache.entries_of(&part.from, part.to.as_deref());
        let mut memory = std::iter::from_fn(|| match order {
            IterationOrder::Ascending => memory.next(),
            IterationOrder::Descending => memory.next_back(),
        })
        .peekable();
        // What is in memory is newer, also if it says that there is nothing.
        let mut disk = entries
            .into_iter()
            .filter(|(key, _)| cache.position(key).is_none())
            .peekable();
        let mut piece = Piece::new();
        while piece.len() < self.step {
            let in_memory = match (memory.peek(), disk.peek()) {
                (Some((a, _)), Some((b, _))) => match order {
                    IterationOrder::Ascending => *a < &b[..],
                    IterationOrder::Descending => *a > &b[..],
                },
                (None, None) => break,
                (m, _) => m.is_some(),
            };
            let entry = if in_memory {
                let (key, value) = memory.next().expect("peeked");
                (
                    Bytes::copy_from_slice(key),
                    Found::InMemory(value.0.clone()),
                )
            } else {
                let (key, value) = disk.next().expect("peeked");
                (key, Found::Loaded(V::read(&value)?))
            };
            match order {
                IterationOrder::Ascending => piece.push_back(entry),
                IterationOrder::Descending => piece.push_front(entry),
            }
        }
        Ok(piece)
    }
}

fn next_step(step: usize) -> usize {
    (step * 4).min(MOST)
}

/// The key that comes right after another one.
fn after(key: &[u8]) -> Bytes {
    [key, &[0]].concat().into()
}

/// The entries of a [`Map`](crate::Map) with keys in a range, see [`Map::range`](crate::Map::range).
#[must_use = "it reads nothing until `next` is called"]
pub struct Range<'a, K, V> {
    walk: Walk<V>,
    /// How many bytes come before the key of an entry.
    prefix: usize,
    map: PhantomData<&'a V>,
    key: PhantomData<fn() -> K>,
}

impl<K: Key, V: Value> Range<'_, K, V> {
    pub(crate) fn new(store: Handle<Shared<V>>, range: KeyRange, prefix: usize) -> Self {
        Range {
            walk: Walk::new(store, range),
            prefix,
            map: PhantomData,
            key: PhantomData,
        }
    }
}

fn read_key<K: Key>(key: &[u8]) -> Result<K> {
    K::read_part(&mut &*key)
}

impl<'a, K: Key, V: Value> Range<'a, K, V> {
    /// The next entry, from the start. Waits if it is not in memory.
    pub async fn next(&mut self) -> Option<(K, Ref<'a, V>)> {
        let next = self.walk.next().await?;
        Some(self.show(next).await)
    }

    /// The next entry from the end.
    pub async fn next_back(&mut self) -> Option<(K, Ref<'a, V>)> {
        let next = self.walk.next_back().await?;
        Some(self.show(next).await)
    }

    async fn show(&self, (key, value): (Bytes, Found<V>)) -> (K, Ref<'a, V>) {
        let store = &self.walk.store;
        match read_key(&key[self.prefix..]) {
            Ok(key) => (key, Ref(value, PhantomData)),
            Err(e) => store.fail(e).await,
        }
    }
}

/// The same, and each entry that comes out is removed, see [`Map::drain`](crate::Map::drain).
#[must_use = "it removes nothing until `next` is called"]
pub struct Drain<'a, K, V> {
    walk: Walk<V>,
    prefix: usize,
    front: Front,
    map: PhantomData<&'a mut V>,
    key: PhantomData<fn() -> K>,
}

/// Only a forward drain from the very beginning can establish an empty prefix.
enum Front {
    Start,
    Following(u64),
    Other,
}

impl<K: Key, V: Value> Drain<'_, K, V> {
    pub(crate) fn new(store: Handle<Shared<V>>, range: KeyRange, prefix: usize) -> Self {
        Drain {
            front: if range.from.is_empty() {
                Front::Start
            } else {
                Front::Other
            },
            walk: Walk::new(store, range),
            prefix,
            map: PhantomData,
            key: PhantomData,
        }
    }

    /// The next entry, from the start. Waits if it is not in memory.
    pub async fn next(&mut self) -> Option<(K, V)> {
        if let Front::Start = self.front {
            // Look only on first use: another handle could have inserted something since drain().
            let cache = self.walk.store.cache.borrow();
            if let Some(last) = &cache.drained {
                self.walk.left.from = after(last);
                // As after passing the empty piece in memory.
                self.walk.step = next_step(self.walk.step);
            }
            self.front = Front::Following(cache.writes);
        }
        let next = self.walk.next().await?;
        Some(self.remove(next).await)
    }

    /// The next entry from the end.
    pub async fn next_back(&mut self) -> Option<(K, V)> {
        self.front = Front::Other;
        let next = self.walk.next_back().await?;
        Some(self.remove(next).await)
    }

    async fn remove(&mut self, (key, value): (Bytes, Found<V>)) -> (K, V) {
        let store = &self.walk.store;
        {
            let mut cache = store.cache.borrow_mut();
            let extends = matches!(self.front, Front::Following(writes) if writes == cache.writes);
            *cache.for_put(&key) = None;
            if extends {
                cache.drained = Some(key.clone());
                self.front = Front::Following(cache.writes);
            }
        }
        let value = match value {
            Found::InMemory(value) => match Arc::try_unwrap(value) {
                Ok(value) => value,
                // Another handle still has a reference. Read a copy just as if it had come from disk.
                Err(shared) => {
                    let mut buf = bytes::BytesMut::new();
                    shared.write(&mut buf);
                    match V::read(&buf) {
                        Ok(value) => value,
                        Err(e) => store.fail(e).await,
                    }
                }
            },
            Found::Loaded(value) => value,
        };
        match read_key(&key[self.prefix..]) {
            Ok(key) => (key, value),
            Err(e) => store.fail(e).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use atomic_refcell::AtomicRefCell;
    use slatedb::object_store::ObjectStore;
    use slatedb::object_store::memory::InMemory;

    use super::*;
    use crate::state::{Changes, FIRST_STORE, Loader, Waits};
    use crate::store::{Cache, StateStore};

    type Model = BTreeMap<Vec<u8>, u64>;

    /// The rest of some range, as in the model, from both ends in any order.
    async fn read(
        store: &Handle<Shared<u64>>,
        model: &mut Model,
        random: &mut fastrand::Rng,
        seed: u64,
    ) {
        let mut bound = || vec![random.u8(..60)];
        let (mut from, to) = (bound(), bound());
        if random.bool() {
            from.clear();
        }
        let to = random.bool().then_some(to);
        let range = KeyRange {
            from: from.clone().into(),
            to: to.clone().map(Into::into),
        };
        let inside = |k: &Vec<u8>| *k >= from && to.as_ref().is_none_or(|t| k < t);
        let mut want: VecDeque<_> = (model.iter())
            .filter(|(k, _)| inside(k))
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        let drains = random.bool();
        // Sometimes the loop ends early.
        let most = random.usize(..want.len() + 5);
        let mut check = |got: Option<(Vec<u8>, u64)>, want: Option<(Vec<u8>, u64)>| {
            assert_eq!(
                got, want,
                "seed {seed}, range {from:?}..{to:?}, drains {drains}"
            );
            if drains && let Some((key, _)) = &want {
                model.remove(key);
            }
        };
        let own = |key: Raw| key.0;
        if drains {
            let mut entries = Drain::<Raw, u64>::new(store.clone(), range, 0);
            for _ in 0..most {
                match random.u8(..3) {
                    0 => check(
                        entries.next_back().await.map(|(k, v)| (own(k), v)),
                        want.pop_back(),
                    ),
                    _ => check(
                        entries.next().await.map(|(k, v)| (own(k), v)),
                        want.pop_front(),
                    ),
                }
            }
        } else {
            let mut entries = Range::<Raw, u64>::new(store.clone(), range, 0);
            for _ in 0..most {
                match random.u8(..3) {
                    0 => check(
                        entries.next_back().await.map(|(k, v)| (own(k), *v)),
                        want.pop_back(),
                    ),
                    _ => check(
                        entries.next().await.map(|(k, v)| (own(k), *v)),
                        want.pop_front(),
                    ),
                }
            }
        }
    }

    /// A key that is just its bytes.
    struct Raw(Vec<u8>);

    impl Key for Raw {
        fn schema() -> crate::KeySchema {
            crate::KeySchema::Bytes
        }

        fn write_part(&self, out: &mut bytes::BytesMut) {
            out.extend_from_slice(&self.0);
        }

        fn read_part(input: &mut &[u8]) -> crate::Result<Self> {
            Ok(Raw(std::mem::take(input).to_vec()))
        }
    }

    fn counts() -> Arc<crate::telemetry::TaskStats> {
        let id = crate::TaskId {
            sub: "in".into(),
            partition: 0,
        };
        crate::Stats::default().task(&id, &[])
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_range_loads_and_keeps_only_a_piece() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = crate::state::tests::open(&objects).await;
        let mut changes = Changes::default();
        for i in 0..100u8 {
            changes.push(FIRST_STORE, &[i], Some(&u64::from(i)));
        }
        db.apply(1, &changes.freeze()).await.unwrap();
        let waits = Arc::<Waits>::default();
        let cache = Arc::new(AtomicRefCell::new(Cache::<Shared<u64>>::new()));
        cache.set_complete(false);
        let loader = Loader::new(db.clone(), FIRST_STORE, 4, waits.clone(), counts());
        let store = Handle {
            cache: cache.clone(),
            loader: Some(Arc::new(loader)),
        };
        let all = KeyRange {
            from: Bytes::new(),
            to: None,
        };
        let mut entries = Range::<Raw, u64>::new(store, all, 0);
        waits
            .unless_failed(async {
                assert_eq!(*entries.next().await.unwrap().1, 0);
                assert_eq!(waits.loaded(), FIRST);
                assert!(cache.len() <= FIRST);
                for i in 1..100 {
                    assert_eq!(*entries.next().await.unwrap().1, i);
                    assert!(cache.len() <= KEEP, "kept {} entries", cache.len());
                }
                assert!(entries.next().await.is_none());
                assert_eq!(waits.loaded(), 100);
                Ok(())
            })
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn draining_in_portions_skips_earlier_deletions() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = crate::state::tests::open(&objects).await;
        let mut changes = Changes::default();
        let end = (7 * KEEP) as u8;
        for i in 0..=end {
            changes.push(FIRST_STORE, &[i], Some(&u64::from(i)));
        }
        db.apply(1, &changes.freeze()).await.unwrap();
        let waits = Arc::<Waits>::default();
        let cache = Arc::new(AtomicRefCell::new(Cache::<Shared<u64>>::new()));
        cache.set_complete(false);
        let store = Handle {
            cache: cache.clone(),
            loader: Some(Arc::new(Loader::new(
                db.clone(),
                FIRST_STORE,
                4,
                waits.clone(),
                counts(),
            ))),
        };
        let due = KeyRange {
            from: Bytes::new(),
            to: Some(vec![end].into()),
        };
        waits
            .unless_failed(async {
                for portion in (0..end).step_by(KEEP) {
                    // Forget a live entry outside the drain. The database still has all the earlier portions.
                    cache
                        .add_loaded(&[end], Some(&u64::from(end).to_be_bytes()))
                        .unwrap();
                    assert!(cache.drop_old(1, 0, usize::MAX, &mut |_| true));
                    let mut drain = Drain::<Raw, u64>::new(store.clone(), due.clone(), 0);
                    for i in portion..portion + KEEP as u8 {
                        let (key, value) = drain.next().await.unwrap();
                        assert_eq!((key.0, value), (vec![i], u64::from(i)));
                    }
                }
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(waits.loaded(), usize::from(end));
        db.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn first_live_entry_after_deletions() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = crate::state::tests::open(&objects).await;
        let mut changes = Changes::default();
        let cache = Arc::new(AtomicRefCell::new(Cache::<Shared<u64>>::new()));
        cache.set_complete(false);
        for i in 0..30u8 {
            changes.push(FIRST_STORE, &[i], Some(&u64::from(i)));
            if usize::from(i) < FIRST {
                cache.borrow_mut().put(&[i], None);
            }
        }
        db.apply(1, &changes.freeze()).await.unwrap();
        let waits = Arc::<Waits>::default();
        let loader = Loader::new(db.clone(), FIRST_STORE, 4, waits.clone(), counts());
        let store = Handle {
            cache,
            loader: Some(Arc::new(loader)),
        };
        let mut entries = Range::<Raw, u64>::new(
            store,
            KeyRange {
                from: Bytes::new(),
                to: None,
            },
            0,
        );
        assert_eq!(*entries.next().await.unwrap().1, FIRST as u64);
        assert!((FIRST + 1..=FIRST + MOST).contains(&waits.loaded()));
        db.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_dirty_tail_is_read_in_pieces_too() {
        for back in [false, true] {
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let db = crate::state::tests::open(&objects).await;
            let mut changes = Changes::default();
            let cache = Arc::new(AtomicRefCell::new(Cache::<Shared<u64>>::new()));
            cache.set_complete(false);
            let key = |n: u8| if back { 99 - n } else { n };
            for i in 0..100u8 {
                if usize::from(i) < KEEP || i == 50 {
                    changes.push(FIRST_STORE, &[key(i)], Some(&u64::from(i)));
                } else {
                    cache
                        .borrow_mut()
                        .put(&[key(i)], Some(Shared(Arc::new(u64::from(i)))));
                }
            }
            db.apply(1, &changes.freeze()).await.unwrap();
            let waits = Arc::<Waits>::default();
            let loader = Loader::new(db.clone(), FIRST_STORE, 4, waits.clone(), counts());
            let store = Handle {
                cache,
                loader: Some(Arc::new(loader)),
            };
            let all = KeyRange {
                from: Bytes::new(),
                to: None,
            };
            let mut entries = Range::<Raw, u64>::new(store, all, 0);
            waits
                .unless_failed(async {
                    for i in 0..100 {
                        let item = if back {
                            entries.next_back().await
                        } else {
                            entries.next().await
                        };
                        assert_eq!(*item.unwrap().1, i);
                        assert!(entries.walk.front.len() < MOST && entries.walk.back.len() < MOST);
                    }
                    assert!(entries.next().await.is_none());
                    Ok(())
                })
                .await
                .unwrap();
            db.close().await.unwrap();
        }
    }

    /// Whatever is in memory, in the database, or newer than there.
    #[tokio::test(start_paused = true)]
    async fn ranges_are_like_those_of_a_plain_map() {
        for seed in 0..200 {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let db = crate::state::tests::open(&store).await;
            let waits = Arc::<Waits>::default();
            let work = async {
                let mut random = fastrand::Rng::with_seed(seed);
                let cache = Arc::new(AtomicRefCell::new(Cache::<Shared<u64>>::new()));
                let loader = Loader::new(db.clone(), FIRST_STORE, 4, waits.clone(), counts());
                let handle = Handle {
                    cache: cache.clone(),
                    loader: Some(Arc::new(loader)),
                };
                let mut model = Model::new();
                for epoch in 1..6 {
                    for _ in 0..random.usize(..40) {
                        let key = vec![random.u8(..60)];
                        let value = random.bool().then(|| random.u64(..100));
                        cache
                            .borrow_mut()
                            .put(&key, value.map(|v| Shared(Arc::new(v))));
                        match value {
                            Some(value) => model.insert(key, value),
                            None => model.remove(&key),
                        };
                    }
                    for _ in 0..random.usize(..8) {
                        read(&handle, &mut model, &mut random, seed).await;
                    }
                    let (mut new, mut all) = (Changes::default(), Changes::default());
                    cache.collect_changes(epoch, FIRST_STORE, &mut new);
                    cache.collect_unapplied(FIRST_STORE, &mut all);
                    db.apply(epoch, &all.freeze()).await?;
                    cache.before_slice(epoch as u16, Some(epoch));
                    if random.bool() {
                        cache.set_complete(false);
                        let some = random.usize(1..60);
                        cache.drop_old(epoch, 0, some, &mut |_| true);
                    }
                }
                Ok(())
            };
            let done = waits.unless_failed(work).await;
            done.unwrap_or_else(|e| panic!("seed {seed}: {e:#}"));
        }
    }
}
