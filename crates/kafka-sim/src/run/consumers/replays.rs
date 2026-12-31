//! Backwards seeks the simulated group must finish before shutdown.

use std::collections::BTreeMap;

use crate::history::Tp;

#[derive(Default)]
pub(in crate::run) struct Replays {
    draining: bool,
    /// A replay belongs to a group partition and survives a change of owner.
    owed: BTreeMap<(u8, Tp), i64>,
}

impl Replays {
    pub fn seek(&mut self, group: u8, tp: Tp, through: i64) {
        if !self.draining {
            let old = self.owed.entry((group, tp)).or_default();
            *old = (*old).max(through);
        }
    }

    pub fn start_draining(&mut self) {
        self.draining = true;
    }

    pub fn is_draining(&self) -> bool {
        self.draining
    }

    pub fn targets(&self, group: u8) -> BTreeMap<Tp, i64> {
        if !self.draining {
            return BTreeMap::new();
        }
        self.owed
            .range((group, Tp(0, i32::MIN))..=(group, Tp(u8::MAX, i32::MAX)))
            .map(|((_, tp), at)| (*tp, *at))
            .collect()
    }

    /// Only a new acknowledgment of an actual cursor, not the offset committed before a seek.
    pub fn acknowledge(&mut self, group: u8, offsets: impl IntoIterator<Item = (Tp, i64)>) {
        if self.draining {
            for (tp, at) in offsets {
                let key = (group, tp);
                if self.owed.get(&key).is_some_and(|through| at >= *through) {
                    self.owed.remove(&key);
                }
            }
        }
    }

    pub fn is_done(&self) -> bool {
        self.draining && self.owed.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_successor_can_finish_the_replay() {
        let mut replays = Replays::default();
        let part = Tp(0, 0);
        replays.seek(1, part, 67);
        replays.seek(1, part, 9);
        replays.acknowledge(1, [(part, 67)]);
        replays.start_draining();
        replays.seek(1, part, 100);
        assert_eq!(replays.targets(1).get(&part), Some(&67));
        replays.acknowledge(1, [(part, 7)]);
        assert!(!replays.is_done());
        replays.acknowledge(2, [(part, 67)]);
        assert!(!replays.is_done());
        replays.acknowledge(1, [(part, 67)]);
        assert!(replays.is_done());
    }
}
