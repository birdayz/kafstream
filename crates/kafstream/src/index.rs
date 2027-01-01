//! Finding entries in memory without waiting for the memory more often than necessary.

/// Tells the processor to load this into its cache meanwhile, because it is needed soon.
#[inline(always)]
pub(crate) fn soon<T>(at: &T) {
    let at = std::ptr::from_ref(at);
    #[cfg(target_arch = "x86_64")]
    // SAFETY: this is only a hint, and does not read anything.
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(at.cast());
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: this is only a hint, and does not read anything.
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{0}]", in(reg) at, options(nostack, preserves_flags, readonly));
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = at;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Place {
    hash: u32,
    /// `EMPTY` if there is none.
    entry: u32,
}

const EMPTY: u32 = u32::MAX;
const NOTHING: Place = Place {
    hash: 0,
    entry: EMPTY,
};

/// Which entry has a key. Whoever has a key looks at the places from that of its hash on, until there is an empty one.
/// Most often that is one piece of memory. The hashes are here too, so nobody has to look at the entries to grow.
///
/// There are many small ones of them, by the first bits of the hash. So when one grows, only little is copied (E-8).
#[derive(Debug, Default)]
pub(crate) struct Index {
    parts: Vec<Part>,
}

const PART_BITS: u32 = 6;
const LEAST: usize = 4;

#[derive(Debug, Default)]
struct Part {
    /// None at all, or a power of two. At least a third of them is empty.
    places: Vec<Place>,
    len: usize,
}

impl Index {
    #[inline(always)]
    fn part(&self, hash: u32) -> Option<&Part> {
        self.parts.get((hash >> (32 - PART_BITS)) as usize)
    }

    fn part_mut(&mut self, hash: u32) -> &mut Part {
        if self.parts.is_empty() {
            self.parts.resize_with(1 << PART_BITS, Part::default);
        }
        &mut self.parts[(hash >> (32 - PART_BITS)) as usize]
    }

    /// `is_it` compares the key of an entry.
    #[inline]
    pub fn find(&self, hash: u32, is_it: impl FnMut(u32) -> bool) -> Option<u32> {
        self.part(hash)?.find(hash, is_it)
    }

    #[inline]
    pub fn soon(&self, hash: u32) {
        if let Some(part) = self.part(hash)
            && !part.places.is_empty()
        {
            soon(&part.places[hash as usize & (part.places.len() - 1)]);
        }
    }

    /// There must not be one with the same key.
    pub fn insert(&mut self, hash: u32, entry: u32) {
        debug_assert_ne!(entry, EMPTY);
        self.part_mut(hash).insert(hash, entry);
    }

    pub fn remove(&mut self, hash: u32, entry: u32) {
        self.part_mut(hash).remove(hash, entry);
    }

    /// The entry is somewhere else now.
    pub fn replace(&mut self, hash: u32, old: u32, new: u32) {
        self.part_mut(hash).replace(hash, old, new);
    }

    pub fn bytes(&self) -> usize {
        let places: usize = self.parts.iter().map(|p| p.places.len()).sum();
        places * size_of::<Place>() + self.parts.len() * size_of::<Part>()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.parts.iter().map(|p| p.len).sum()
    }

    #[cfg(test)]
    fn check(&self) {
        for p in &self.parts {
            assert!(p.places.is_empty() || p.len * 3 <= p.places.len() * 2);
            assert!(p.places.len() <= LEAST || p.len * 8 >= p.places.len());
        }
    }
}

impl Part {
    #[inline]
    fn next(&self, i: usize) -> usize {
        (i + 1) & (self.places.len() - 1)
    }

    #[inline]
    fn find(&self, hash: u32, mut is_it: impl FnMut(u32) -> bool) -> Option<u32> {
        if self.places.is_empty() {
            return None;
        }
        let mut i = hash as usize & (self.places.len() - 1);
        loop {
            let place = self.places[i];
            if place.entry == EMPTY {
                return None;
            }
            if place.hash == hash && is_it(place.entry) {
                return Some(place.entry);
            }
            i = self.next(i);
        }
    }

    fn insert(&mut self, hash: u32, entry: u32) {
        if (self.len + 1) * 3 > self.places.len() * 2 {
            self.resize((self.places.len() * 2).max(LEAST));
        }
        self.put(Place { hash, entry });
        self.len += 1;
    }

    fn resize(&mut self, places: usize) {
        for old in std::mem::replace(&mut self.places, vec![NOTHING; places]) {
            if old.entry != EMPTY {
                self.put(old);
            }
        }
    }

    fn put(&mut self, new: Place) {
        let mut i = new.hash as usize & (self.places.len() - 1);
        while self.places[i].entry != EMPTY {
            i = self.next(i);
        }
        self.places[i] = new;
    }

    /// Where the entry is.
    fn place(&self, hash: u32, entry: u32) -> Option<usize> {
        if self.places.is_empty() {
            return None;
        }
        let mut i = hash as usize & (self.places.len() - 1);
        while self.places[i].entry != entry {
            if self.places[i].entry == EMPTY {
                return None;
            }
            i = self.next(i);
        }
        Some(i)
    }

    fn replace(&mut self, hash: u32, old: u32, new: u32) {
        let i = self.place(hash, old).expect("it is in the index");
        self.places[i].entry = new;
    }

    fn remove(&mut self, hash: u32, entry: u32) {
        let Some(mut hole) = self.place(hash, entry) else {
            return;
        };
        let mask = self.places.len() - 1;
        // Those behind it would not be found any more. So each of them moves here, unless its own place is after this one.
        let mut i = hole;
        loop {
            i = self.next(i);
            let place = self.places[i];
            if place.entry == EMPTY {
                break;
            }
            let home = place.hash as usize & mask;
            if i.wrapping_sub(home) & mask >= i.wrapping_sub(hole) & mask {
                self.places[hole] = place;
                hole = i;
            }
        }
        self.places[hole] = NOTHING;
        self.len -= 1;
        if self.places.len() > LEAST && self.len * 8 < self.places.len() {
            self.resize(self.places.len() / 2);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// With few different hashes, so that there are long rows of others in between, also around the end.
    #[test]
    fn is_like_a_map() {
        for seed in 0..500 {
            let mut random = fastrand::Rng::with_seed(seed);
            let hashes = [3, 17, 200, u32::MAX][random.usize(..4)];
            let spread = random.u32(1..5);
            let mut index = Index::default();
            let mut model = BTreeMap::<u32, u32>::new();
            for _ in 0..random.usize(1..400) {
                let entry = random.u32(..100);
                let hash = |entry: u32| {
                    (entry.wrapping_mul(0x9e37_79b9) % hashes)
                        .wrapping_mul(spread)
                        .wrapping_sub(2)
                };
                match (model.contains_key(&entry), random.bool()) {
                    (false, true) => {
                        index.insert(hash(entry), entry);
                        model.insert(entry, hash(entry));
                    }
                    (_, false) => {
                        index.remove(hash(entry), entry);
                        model.remove(&entry);
                    }
                    _ => {
                        // It moves somewhere else, and back.
                        index.replace(hash(entry), entry, 1000);
                        assert_eq!(index.find(hash(entry), |e| e == 1000), Some(1000));
                        index.replace(hash(entry), 1000, entry);
                    }
                }
                assert_eq!(index.len(), model.len());
                for entry in 0..100 {
                    let found = index.find(hash(entry), |e| e == entry);
                    assert_eq!(found.is_some(), model.contains_key(&entry), "seed {seed}");
                }
                index.check();
            }
        }
    }
}
