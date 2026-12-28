//! How much of the state may be in memory (`docs/spec/19-elasticity.md`).
//!
//! The stores count what they hold. Whatever else the process needs is measured: it is the difference between what the
//! container uses and what the stores have counted. The stores get what is left of the limit after that and a reserve.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::machine::Machine;
use crate::store::Sample;

/// How often everything is measured.
pub(crate) const EVERY: Duration = Duration::from_millis(200);
/// The time in steps, because an entry has only two bytes for when it was used.
const TICK: Duration = Duration::from_millis(125);
/// An hour. Whatever was not used for longer is not needed (E-10).
pub(crate) const OLDEST: u16 = 8 * 3600;
/// Memory that was given back can still be missing for so many steps.
const RETURNED: usize = 50;
/// By then, dropping should have helped.
const STUCK: u32 = 5;
/// While the memory is almost full, one task after the other has a turn, for so many records. Not for some time, because
/// slow functions need no more memory than others.
const TRICKLE: Duration = Duration::from_secs(1);
pub(crate) const TURN: usize = 1000;

const MIB: u64 = 1 << 20;

/// What stays free (E-3).
pub(crate) fn reserve(limit: u64) -> u64 {
    (limit / 5).clamp(100 * MIB, 1024 * MIB).min(limit / 2)
}

/// What the reserve leaves.
pub(crate) fn target(limit: u64) -> u64 {
    limit - reserve(limit)
}

/// Decides from what is measured, and does nothing else. So it can be tested, and is in `Memory.lean`.
#[derive(Debug, Default)]
pub(crate) struct Control {
    /// What the stores have held in the last steps.
    held: VecDeque<u64>,
    /// For so many steps, the stores have held too much.
    above: u32,
    /// What everything else needs.
    rest: u64,
    hold: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Plan {
    /// So much may be in the stores.
    pub budget: u64,
    /// Dropping does not help, because the database does not have the changes yet.
    pub tight: bool,
    /// The reserve is half used up. So nothing new is read.
    pub hold: bool,
}

impl Control {
    /// `soon` is what the limit will be.
    pub fn step(&mut self, limit: u64, soon: u64, used: u64, held: u64) -> Plan {
        self.held.push_back(held);
        if self.held.len() > RETURNED {
            self.held.pop_front();
        }
        // Memory that entries have given back is not always free at once. If that counted as something that others need, even
        // more would be dropped.
        let most = self.held.iter().copied().max().unwrap_or(held);
        let rest = used.saturating_sub(most);
        // More right now, less slowly: some work comes and goes, such as compactions.
        self.rest = rest.max(self.rest - self.rest.saturating_sub(rest).div_ceil(RETURNED as u64));
        // If there will be less, only the state makes room for that. Everything else goes on as long as it can.
        let wanted = self::target(soon.min(limit));
        let (target, reserve) = (target(limit), reserve(limit));
        // Stores only grow into memory that is free right now. So wherever this is wrong, they do not make it worse.
        let free = wanted.saturating_sub(used);
        self.hold = match self.hold {
            true => used > target + reserve / 4,
            false => used > target + reserve / 2,
        };
        let mut budget = wanted.saturating_sub(self.rest).min(held + free);
        if self.hold {
            // Close to the limit, it is better to drop too much than to be killed.
            budget = budget.min(held.saturating_sub(used - target));
        }
        self.above = if held > budget { self.above + 1 } else { 0 };
        Plan {
            tight: self.hold || self.above > STUCK,
            budget,
            hold: self.hold,
        }
    }
}

/// What tasks are asked to do.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Order {
    /// Drop entries that were not used since then, in ticks.
    pub until: u64,
    /// Until the stores hold so much.
    pub goal: u64,
}

/// Shared by all tasks of an instance.
pub(crate) struct Memory {
    started: Instant,
    /// What all stores hold.
    held: AtomicI64,
    budget: AtomicU64,
    tasks: Mutex<BTreeMap<u64, Arc<Held>>>,
    next: AtomicU64,
    orders: watch::Sender<Order>,
    /// If the stores hold more than that, there is no time to wait for the next step.
    line: AtomicU64,
    hold: watch::Sender<bool>,
    tight: AtomicBool,
    pub look: Look,
}

/// For [`Stats`](crate::Stats).
#[derive(Default)]
pub(crate) struct Look {
    pub limit: AtomicU64,
    pub used: AtomicU64,
    pub held: AtomicU64,
    pub budget: AtomicU64,
    /// In milliseconds, since entries that were dropped last had been used.
    pub age: AtomicU64,
    pub dropped: AtomicU64,
    /// In milliseconds.
    pub held_up: AtomicU64,
}

struct Held {
    bytes: AtomicI64,
    /// Some of its entries: when they were used, and how many bytes each of them stands for.
    samples: Mutex<Vec<(u64, u64)>>,
}

impl Default for Memory {
    fn default() -> Self {
        Memory {
            started: Instant::now(),
            held: AtomicI64::new(0),
            budget: AtomicU64::new(0),
            tasks: Mutex::default(),
            next: AtomicU64::new(0),
            orders: watch::Sender::default(),
            line: AtomicU64::new(u64::MAX),
            hold: watch::Sender::default(),
            tight: AtomicBool::new(false),
            look: Look::default(),
        }
    }
}

impl Memory {
    pub fn tick(&self) -> u64 {
        // Not from zero, so that there is something before it.
        u64::from(OLDEST) + (self.started.elapsed().as_millis() / TICK.as_millis()) as u64
    }

    pub fn held(&self) -> u64 {
        self.held.load(Relaxed).max(0) as u64
    }

    pub fn budget(&self) -> u64 {
        self.budget.load(Relaxed)
    }

    pub fn is_tight(&self) -> bool {
        self.tight.load(Relaxed) || self.on_hold()
    }

    pub fn on_hold(&self) -> bool {
        *self.hold.borrow() || self.held() > self.line.load(Relaxed)
    }

    pub fn orders(&self) -> watch::Receiver<Order> {
        self.orders.subscribe()
    }

    /// While the memory is almost full, each task still has a turn so often. So nothing waits forever (E-7), and each
    /// has its turn: if they shared it, the same one could get it every time.
    pub fn pause(&self) -> Duration {
        let tasks = self.tasks.lock().len().clamp(1, 10);
        TRICKLE * tasks as u32
    }

    /// Until there can be room again.
    pub async fn changes(&self) {
        let mut hold = self.hold.subscribe();
        // Nobody says when the stores hold less.
        let _ = tokio::time::timeout(EVERY, hold.changed()).await;
    }

    /// Looks at the machine again. Returns the limit if it is another one than before.
    pub fn step(&self, control: &mut Control, machine: &dyn Machine) -> Option<u64> {
        let held = self.held();
        let room = machine.memory(held);
        let was_on_hold = self.on_hold();
        let soon = machine.wish().map_or(room.limit, |w| w.min(room.limit));
        let plan = control.step(room.limit, soon, room.used, held);
        self.budget.store(plan.budget, Relaxed);
        self.line
            .store(plan.budget + reserve(room.limit) / 2, Relaxed);
        self.hold
            .send_if_modified(|h| std::mem::replace(h, plan.hold) != plan.hold);
        let too_much = held > plan.budget;
        self.tight.store(plan.tight, Relaxed);
        if too_much {
            // A bit more, so that there is not something to do in each step.
            let goal = plan.budget - plan.budget / 20;
            if let Some(until) = self.oldest(held - goal) {
                let age = self.tick().saturating_sub(until);
                let age = age * TICK.as_millis() as u64;
                self.look.age.store(age, Relaxed);
                self.orders.send_replace(Order { until, goal });
            }
        }
        if was_on_hold {
            let step = EVERY.as_millis() as u64;
            self.look.held_up.fetch_add(step, Relaxed);
        }
        self.look.used.store(room.used, Relaxed);
        self.look.held.store(held, Relaxed);
        self.look.budget.store(plan.budget, Relaxed);
        let before = self.look.limit.swap(soon, Relaxed);
        (before.abs_diff(soon) > before / 10).then_some(soon)
    }

    /// If everything goes that was not used since then, it is about so many bytes (E-4).
    fn oldest(&self, bytes: u64) -> Option<u64> {
        let mut all: Vec<(u64, u64)> = Vec::new();
        for task in self.tasks.lock().values() {
            all.extend(&*task.samples.lock());
        }
        all.sort_unstable();
        let mut sum = 0;
        let enough = all.iter().find(|(_, bytes_of)| {
            sum += bytes_of;
            sum >= bytes
        });
        enough.or(all.last()).map(|(at, _)| *at)
    }
}

/// What one task holds. Nothing any more when it ends.
pub(crate) struct Share {
    memory: Arc<Memory>,
    id: u64,
    held: Arc<Held>,
}

impl Share {
    pub fn new(memory: Arc<Memory>) -> Self {
        let id = memory.next.fetch_add(1, Relaxed);
        let held = Arc::new(Held {
            bytes: AtomicI64::new(0),
            samples: Mutex::default(),
        });
        memory.tasks.lock().insert(id, held.clone());
        Share { memory, id, held }
    }

    pub fn set(&self, bytes: u64) {
        let before = self.held.bytes.swap(bytes as i64, Relaxed);
        self.memory.held.fetch_add(bytes as i64 - before, Relaxed);
    }

    pub fn dropped(&self, bytes: u64) {
        self.held.bytes.fetch_sub(bytes as i64, Relaxed);
        self.memory.held.fetch_sub(bytes as i64, Relaxed);
        self.memory.look.dropped.fetch_add(1, Relaxed);
    }

    pub fn samples(&self, samples: &[Sample]) {
        let now = self.memory.tick();
        let at = |s: &Sample| (now - u64::from(s.age.min(OLDEST)), s.bytes);
        *self.held.samples.lock() = samples.iter().map(at).collect();
    }

    /// Whether more state may be loaded that nobody has asked for. Whoever has just come does not have to wait until others
    /// have dropped something, up to its part of the whole.
    pub fn has_room(&self) -> bool {
        let budget = self.memory.budget();
        let part = budget / self.memory.tasks.lock().len().max(1) as u64;
        let own = self.held.bytes.load(Relaxed).max(0) as u64;
        !self.memory.on_hold() && (self.memory.held() < budget || own < part)
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        self.set(0);
        self.memory.tasks.lock().remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    /// A process: stores that want to grow, others, and an allocator that gives memory back late.
    struct Process {
        control: Control,
        plan: Plan,
        held: u64,
        used: u64,
        /// Of what is given back, so many percent per step.
        returns: u64,
    }

    impl Process {
        fn new(returns: u64) -> Self {
            Process {
                control: Control::default(),
                plan: Plan {
                    budget: 0,
                    tight: false,
                    hold: false,
                },
                held: 0,
                used: 0,
                returns,
            }
        }

        fn step(&mut self, limit: u64, rest: u64, grows: u64) {
            let real = self.held + rest;
            let spare = self.used.saturating_sub(real);
            self.used = real + spare - (spare * self.returns).div_ceil(100);
            self.plan = self.control.step(limit, limit, self.used, self.held);
            if self.held > self.plan.budget {
                self.held = self.plan.budget - self.plan.budget / 20;
            } else if !self.plan.hold {
                self.held += grows;
            }
        }
    }

    /// From anywhere, the stores get what others leave, and do not go up and down.
    #[test]
    fn finds_the_budget_and_stays_there() {
        for seed in 0..300 {
            let mut random = fastrand::Rng::with_seed(seed);
            let mut p = Process::new(random.u64(1..=100));
            let limit = random.u64(GIB / 4..16 * GIB);
            let some = target(limit);
            for _ in 0..200 {
                let (limit, rest) = (random.u64(GIB / 4..16 * GIB), random.u64(..2 * GIB));
                for _ in 0..random.u8(1..20) {
                    p.step(limit, rest, random.u64(..limit / 50));
                }
            }
            let rest = random.u64(..some / 2);
            let grows = random.u64(limit / 5000..reserve(limit) / 8);
            for _ in 0..3000 {
                p.step(limit, rest, grows);
            }
            for _ in 0..500 {
                p.step(limit, rest, grows);
                assert!(!p.plan.hold, "seed {seed}");
                assert!(
                    p.used <= some + 2 * grows,
                    "seed {seed}: {} of {some}",
                    p.used
                );
                assert!(
                    p.held + rest >= some / 10 * 8,
                    "seed {seed}: {} + {rest} of {some}",
                    p.held
                );
            }
        }
    }

    /// Whatever happens at once, up to half of the reserve in each step, it is not over the limit.
    #[test]
    fn a_burst_does_not_get_over_the_limit() {
        for seed in 0..300 {
            let mut random = fastrand::Rng::with_seed(seed);
            let mut p = Process::new(random.u64(20..=100));
            let limit = random.u64(GIB / 4..16 * GIB);
            for _ in 0..1000 {
                p.step(limit, 0, limit / 100);
            }
            let mut rest = 0;
            while rest < target(limit) / 2 {
                rest += random.u64(1..reserve(limit) / 4);
                p.step(limit, rest, 0);
                assert!(p.used <= limit, "seed {seed}: {} of {limit}", p.used);
            }
        }
    }

    /// Kubernetes only makes the limit smaller if there is room, so somebody has to make it.
    #[test]
    fn makes_room_for_a_smaller_limit() {
        let mut p = Process::new(50);
        for _ in 0..1000 {
            p.step(4 * GIB, GIB / 2, GIB / 100);
        }
        assert!(p.used > 3 * GIB);
        for _ in 0..200 {
            p.plan = p.control.step(4 * GIB, GIB, p.used, p.held);
            assert!(!p.plan.hold);
            p.held = p.held.min(p.plan.budget);
            p.used = p.held + GIB / 2;
        }
        assert!(p.used < GIB && p.held > GIB / 5, "{} {}", p.used, p.held);
        // That is not enough for the rest. So nothing is left of the state, and everything else goes on.
        let plan = p.control.step(4 * GIB, GIB / 4, p.used, p.held);
        assert_eq!((plan.budget, plan.hold), (0, false));
    }

    #[test]
    fn the_oldest_of_all_tasks_go_first() {
        let memory = Arc::new(Memory::default());
        let (a, b) = (Share::new(memory.clone()), Share::new(memory.clone()));
        let sample = |age, bytes| Sample { age, bytes };
        a.set(300);
        a.samples(&[sample(1, 100), sample(50, 100), sample(3, 100)]);
        b.set(200);
        b.samples(&[sample(2, 100), sample(4, 100)]);
        let age = |bytes| memory.tick() - memory.oldest(bytes).unwrap();
        assert_eq!((age(100), age(101), age(250), age(10_000)), (50, 4, 3, 1));
        assert_eq!(memory.held(), 500);
        drop(a);
        assert_eq!((memory.held(), age(100)), (200, 4));
        b.dropped(50);
        assert_eq!(memory.held(), 150);
    }
}
