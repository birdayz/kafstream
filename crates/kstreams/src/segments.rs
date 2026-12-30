//! A list that grows and shrinks in small steps (E-8 in `docs/spec`).

use std::mem::ManuallyDrop;
use std::ops::{Index, IndexMut};
use std::ptr::NonNull;

const BITS: u32 = 12;
pub(crate) const SEGMENT: usize = 1 << BITS;

/// A `Vec` that is full moves everything to a place of twice the size, and needs both for a moment. This one only gets
/// another piece.
///
/// So nothing ever moves, and changing one element does not touch the others: a reference to one of them stays valid while
/// others are changed or added. Functions rely on that (`Map::get`).
pub(crate) struct Segments<T> {
    /// Each has room for `SEGMENT` elements. Memory that was never used costs nothing.
    pieces: Vec<NonNull<T>>,
    len: usize,
}

// SAFETY: it owns its elements, like a `Vec`.
unsafe impl<T: Send> Send for Segments<T> {}
// SAFETY: as above.
unsafe impl<T: Sync> Sync for Segments<T> {}

impl<T> Segments<T> {
    pub fn new() -> Self {
        Segments {
            pieces: Vec::new(),
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn segments(&self) -> usize {
        self.pieces.len()
    }

    pub fn push(&mut self, x: T) {
        if self.len == self.pieces.len() * SEGMENT {
            let mut piece = ManuallyDrop::new(Vec::with_capacity(SEGMENT));
            self.pieces
                .push(NonNull::new(piece.as_mut_ptr()).expect("never null"));
        }
        // SAFETY: there is room for it, and nothing in that place yet.
        unsafe { self.place(self.len).write(x) };
        self.len += 1;
    }

    #[inline(always)]
    fn place(&self, i: usize) -> NonNull<T> {
        // SAFETY: it is inside of the piece.
        unsafe { self.pieces[i >> BITS].add(i & (SEGMENT - 1)) }
    }

    /// Gives back the memory of all pieces after the first `n`.
    pub fn truncate(&mut self, n: usize) {
        while self.pieces.len() > n {
            let before = (self.pieces.len() - 1) * SEGMENT;
            let piece = self.pieces.pop().expect("there is more than none");
            // SAFETY: it was made by a `Vec` with this capacity, and this is how many of it are used.
            drop(unsafe { Vec::from_raw_parts(piece.as_ptr(), self.len - before, SEGMENT) });
            self.len = before;
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        (0..self.len).map(|i| &self[i])
    }
}

impl<T> Drop for Segments<T> {
    fn drop(&mut self) {
        self.truncate(0);
    }
}

impl<T> Index<usize> for Segments<T> {
    type Output = T;

    #[inline(always)]
    fn index(&self, i: usize) -> &T {
        assert!(i < self.len);
        // SAFETY: there is something in that place.
        unsafe { self.place(i).as_ref() }
    }
}

impl<T> IndexMut<usize> for Segments<T> {
    #[inline(always)]
    fn index_mut(&mut self, i: usize) -> &mut T {
        assert!(i < self.len);
        // SAFETY: as above, and nobody else can have it.
        unsafe { self.place(i).as_mut() }
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::*;

    #[test]
    fn grows_and_shrinks_and_nothing_moves() {
        let one = Rc::new(());
        let mut all = Segments::new();
        for i in 0..2 * SEGMENT + 10 {
            all.push((i, one.clone()));
        }
        let first: *const _ = &all[0];
        assert_eq!((all.len(), all.segments()), (2 * SEGMENT + 10, 3));
        assert!(all.iter().map(|x| x.0).eq(0..2 * SEGMENT + 10));
        all[5000].0 = 1;
        assert_eq!(all[5000].0, 1);
        all.truncate(1);
        assert_eq!((all.len(), all.segments()), (SEGMENT, 1));
        assert_eq!(Rc::strong_count(&one), SEGMENT + 1);
        assert_eq!(first, &raw const all[0]);
        all.push((7, one.clone()));
        assert_eq!(all[SEGMENT].0, 7);
        drop(all);
        assert_eq!(Rc::strong_count(&one), 1);
    }
}
