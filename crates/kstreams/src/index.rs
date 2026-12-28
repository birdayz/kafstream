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
#[derive(Debug, Default)]
pub(crate) struct Index {
    /// None at all, or a power of two. At least a third of them is empty.
    places: Vec<Place>,
    len: usize,
}

impl Index {
    #[inline]
    fn next(&self, i: usize) -> usize {
        (i + 1) & (self.places.len() - 1)
    }

    /// `is_it` compares the key of an entry.
    #[inline]
    pub fn find(&self, hash: u32, mut is_it: impl FnMut(u32) -> bool) -> Option<u32> {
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

    #[inline]
    pub fn soon(&self, hash: u32) {
        if !self.places.is_empty() {
            soon(&self.places[hash as usize & (self.places.len() - 1)]);
        }
    }

    /// There must not be one with the same key.
    pub fn insert(&mut self, hash: u32, entry: u32) {
        debug_assert_ne!(entry, EMPTY);
        if (self.len + 1) * 3 > self.places.len() * 2 {
            let places = vec![NOTHING; (self.places.len() * 2).max(16)];
            for old in std::mem::replace(&mut self.places, places) {
                if old.entry != EMPTY {
                    self.put(old);
                }
            }
        }
        self.put(Place { hash, entry });
        self.len += 1;
    }

    fn put(&mut self, new: Place) {
        let mut i = new.hash as usize & (self.places.len() - 1);
        while self.places[i].entry != EMPTY {
            i = self.next(i);
        }
        self.places[i] = new;
    }

    pub fn remove(&mut self, hash: u32, entry: u32) {
        if self.places.is_empty() {
            return;
        }
        let mask = self.places.len() - 1;
        let mut hole = hash as usize & mask;
        while self.places[hole].entry != entry {
            if self.places[hole].entry == EMPTY {
                return;
            }
            hole = self.next(hole);
        }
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
                    _ => {}
                }
                assert_eq!(index.len, model.len());
                for entry in 0..100 {
                    let found = index.find(hash(entry), |e| e == entry);
                    assert_eq!(found.is_some(), model.contains_key(&entry), "seed {seed}");
                }
                assert!(index.places.is_empty() || index.len * 3 <= index.places.len() * 2);
            }
        }
    }
}
