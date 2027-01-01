//! Steps that hold back what they send, until it is final (W-15 in `docs/spec`).
//!
//! What comes from them has a time before that of the task. So for the steps behind them it is earlier than for the
//! task. Otherwise they would take these results for late ones.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

/// Lets a result with the time `t` pass once the time has reached `t + 1 + wait`.
#[derive(Debug)]
pub(crate) struct Gate {
    pub id: usize,
    /// Known when the topology is complete.
    pub wait: Arc<AtomicI64>,
    /// If it does not look at every moment, but at multiples of a part of this.
    pub coarse: Option<i64>,
    /// The gates that its input comes through.
    pub before: Vec<Arc<Gate>>,
}

impl Gate {
    pub fn wait(&self) -> i64 {
        self.wait.load(Relaxed)
    }

    /// The last moment at which it has looked, if it has done all its work.
    pub fn looked(&self, now: i64) -> i64 {
        match self.coarse {
            None => now,
            Some(of) => {
                let step = (of.min(self.wait().max(1)) / 4).clamp(1, 1000);
                now.div_euclid(step) * step
            }
        }
    }
}

/// What a task knows about its gates.
pub(crate) struct Gates {
    /// The time at the last tick of each gate. Without one, there may be work left from before the start.
    pub seen: Vec<Option<i64>>,
    /// The lowest time of what has to pass but has not yet, because there was too much at once.
    open: Vec<Option<i64>>,
}

impl Gates {
    pub fn new(n: usize) -> Self {
        Gates {
            seen: vec![None; n],
            open: vec![None; n],
        }
    }

    pub fn ticked(&mut self, gate: &Gate, now: i64, open: Option<i64>) {
        self.seen[gate.id] = Some(time_behind(now, &gate.before, self));
        self.open[gate.id] = open;
    }
}

/// Everything that comes through these gates from here on has at least this time.
pub(crate) fn time_behind(now: i64, gates: &[Arc<Gate>], state: &Gates) -> i64 {
    let time = |gate: &Arc<Gate>| {
        let before = time_behind(now, &gate.before, state);
        let passed = gate.looked(before).saturating_sub(gate.wait());
        state.open[gate.id].map_or(passed, |open| open.min(passed))
    };
    gates.iter().map(time).fold(now, i64::min)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_gate_adds_its_wait() {
        let gate = |id, wait, coarse, before| {
            Arc::new(Gate {
                id,
                wait: Arc::new(AtomicI64::new(wait)),
                coarse,
                before,
            })
        };
        let first = gate(0, 60, None, vec![]);
        let second = gate(1, 40, Some(80), vec![first.clone()]);
        let mut state = Gates::new(2);
        assert_eq!(time_behind(1000, &[], &state), 1000);
        assert_eq!(time_behind(1000, std::slice::from_ref(&first), &state), 940);
        // It looks every 10 ms.
        assert_eq!(
            time_behind(1009, std::slice::from_ref(&second), &state),
            900
        );
        state.ticked(&first, 1000, Some(700));
        assert_eq!(time_behind(1009, std::slice::from_ref(&first), &state), 700);
        assert_eq!(
            time_behind(1009, &[first.clone(), second.clone()], &state),
            660
        );
        state.ticked(&first, 1000, None);
        assert_eq!(time_behind(1009, &[first], &state), 949);
        assert_eq!(state.seen, [Some(1000), None]);
    }
}
