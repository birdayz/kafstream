//! A list that grows and shrinks in small steps (E-8 in `docs/spec`).

use std::ops::{Index, IndexMut};

const BITS: u32 = 12;
pub(crate) const SEGMENT: usize = 1 << BITS;

/// A `Vec` that is full moves everything to a place of twice the size, and needs both for a moment. This one only gets
/// another piece. The first piece is a plain `Vec`, because most lists are short.
pub(crate) struct Segments<T>(Vec<Vec<T>>);

impl<T> Segments<T> {
    pub fn new() -> Self {
        Segments(Vec::new())
    }

    pub fn len(&self) -> usize {
        match self.0.split_last() {
            Some((last, before)) => before.len() * SEGMENT + last.len(),
            None => 0,
        }
    }

    pub fn segments(&self) -> usize {
        self.0.len()
    }

    pub fn push(&mut self, x: T) {
        match self.0.last_mut() {
            Some(last) if last.len() < SEGMENT => last.push(x),
            None => self.0.push(vec![x]),
            Some(_) => {
                let mut next = Vec::with_capacity(SEGMENT);
                next.push(x);
                self.0.push(next);
            }
        }
    }

    /// Gives back the memory of all pieces after the first `n`.
    pub fn truncate(&mut self, n: usize) {
        self.0.truncate(n);
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.0.iter().flatten()
    }
}

impl<T> Index<usize> for Segments<T> {
    type Output = T;

    #[inline(always)]
    fn index(&self, i: usize) -> &T {
        &self.0[i >> BITS][i & (SEGMENT - 1)]
    }
}

impl<T> IndexMut<usize> for Segments<T> {
    #[inline(always)]
    fn index_mut(&mut self, i: usize) -> &mut T {
        &mut self.0[i >> BITS][i & (SEGMENT - 1)]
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
