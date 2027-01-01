//! What tasks do all the time (X-9 in `docs/spec`).

use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

/// What a task does, or what it waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Activity {
    /// Starts an attempt, including a restart.
    Start,
    /// Runs, in functions of the application or for them.
    Busy,
    /// Could run, but others have the CPUs.
    Cpu,
    /// Loads entries that are not in memory.
    State,
    /// Calls of `map_async` are open, or a function waits for something of its own.
    Calls,
    /// Waits to send, including a full lane waiting for an earlier record.
    Output,
    /// The memory is almost full.
    Memory,
    /// There are records, but they are not here yet.
    Input,
    /// There are none.
    Idle,
}

use Activity::*;

impl Activity {
    const ALL: [Activity; 9] = [Start, Busy, Cpu, State, Calls, Output, Memory, Input, Idle];

    pub fn name(self) -> &'static str {
        match self {
            Start => "start",
            Busy => "busy",
            Cpu => "cpu",
            State => "state",
            Calls => "calls",
            Output => "output",
            Memory => "memory",
            Input => "input",
            Idle => "idle",
        }
    }
}

type Times = [Duration; Activity::ALL.len()];

/// Where the time of a task went. At each moment it does exactly one thing.
pub(crate) struct Spent(Mutex<Now>);

struct Now {
    /// `None` if nobody runs the task here.
    does: Option<Activity>,
    since: Instant,
    /// What it waits for when it stops running.
    reason: Activity,
    waiting: [usize; Activity::ALL.len()],
    times: Times,
}

impl Default for Spent {
    fn default() -> Self {
        Spent(Mutex::new(Now {
            does: None,
            since: Instant::now(),
            reason: Start,
            waiting: [0; Activity::ALL.len()],
            times: Times::default(),
        }))
    }
}

impl Now {
    fn goes_on_with(&mut self, next: Option<Activity>) {
        let now = Instant::now();
        if let Some(does) = self.does {
            self.times[does as usize] += now - self.since;
        }
        (self.does, self.since) = (next, now);
    }
}

struct Waiting<'a>(&'a Spent, Activity);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.0.lock().waiting[self.1 as usize] -= 1;
    }
}

impl Spent {
    /// A lane can finish or abandon its wait while other lanes are still waiting.
    pub fn waiting(&self, reason: Activity) -> impl Drop + '_ {
        self.0.lock().waiting[reason as usize] += 1;
        Waiting(self, reason)
    }

    pub fn waits_for(&self, reason: Activity) {
        self.0.lock().reason = reason;
    }

    /// Called while running, at slice boundaries (A-51). Only count time actually parked
    /// for state, once even if several reads overlapped in a tick or in different lanes.
    pub fn state_time(&self) -> Duration {
        self.0.lock().times[State as usize]
    }

    /// All of it, up to now.
    pub fn all(&self) -> [(Activity, Duration); Activity::ALL.len()] {
        let now = self.0.lock();
        let since = now.since.elapsed();
        Activity::ALL.map(|a| {
            let until_now = if now.does == Some(a) {
                since
            } else {
                Duration::ZERO
            };
            (a, now.times[a as usize] + until_now)
        })
    }
}

/// From the scheduler.
impl Spent {
    pub fn waits_for_a_turn(&self) {
        self.0.lock().goes_on_with(Some(Cpu));
    }

    pub fn runs(&self) {
        self.0.lock().goes_on_with(Some(Busy));
    }

    /// `again` says that it could go on right away.
    pub fn stops(&self, again: bool) {
        let mut now = self.0.lock();
        let next = if again {
            Cpu
        } else if now.waiting[Output as usize] != 0 {
            Output
        } else if now.waiting[State as usize] != 0 {
            State
        } else {
            now.reason
        };
        now.goes_on_with(Some(next));
    }

    pub fn ends(&self) {
        self.0.lock().goes_on_with(None);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::scheduler::{Scheduler, pass_turn};

    #[tokio::test(start_paused = true)]
    async fn waiting_for_the_first_turn_counts_too() {
        let scheduler = Scheduler::new(1);
        let spent = Arc::<Spent>::default();
        let done = scheduler.spawn(async {}, Arc::default(), spent.clone());
        tokio::time::advance(Duration::from_secs(2)).await;
        let _workers = scheduler.start(1);
        done.await.unwrap();
        assert_eq!(spent.all()[Cpu as usize].1, Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn each_attempt_starts_again() {
        let scheduler = Scheduler::new(1);
        let _workers = scheduler.start(1);
        let spent = Arc::<Spent>::default();
        let first = spent.clone();
        let stop = async move {
            first.waits_for(Output);
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        scheduler
            .spawn(stop, Arc::default(), spent.clone())
            .await
            .unwrap();
        let start = tokio::time::sleep(Duration::from_secs(2));
        scheduler
            .spawn(start, Arc::default(), spent.clone())
            .await
            .unwrap();
        assert_eq!(spent.all()[Start as usize].1, Duration::from_secs(2));
        assert_eq!(spent.all()[Output as usize].1, Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_has_a_reason() {
        let spent = Arc::new(Spent::default());
        let work = {
            let spent = spent.clone();
            async move {
                let sleep = |s| tokio::time::sleep(Duration::from_secs(s));
                sleep(1).await;
                for (reason, s) in [(State, 2), (Calls, 3), (Idle, 4), (State, 5)] {
                    spent.waits_for(reason);
                    sleep(s).await;
                }
                spent.waits_for(Output);
                std::future::pending::<()>().await;
            }
        };
        let scheduler = Scheduler::new(1);
        let workers = scheduler.start(1);
        drop(scheduler.spawn(work, Arc::default(), spent.clone()));
        let is = |expected: &[(Activity, u64)]| {
            for (a, s) in spent.all() {
                let e = expected.iter().find(|(e, _)| *e == a).map_or(0, |e| e.1);
                assert_eq!(s.as_secs_f64().round() as u64, e, "{a:?}");
            }
        };
        tokio::time::sleep(Duration::from_secs(20)).await;
        let all = [(Start, 1), (State, 7), (Calls, 3), (Idle, 4), (Output, 5)];
        is(&all);
        drop(workers);
        // Nobody runs it anymore.
        tokio::time::sleep(Duration::from_secs(20)).await;
        is(&all);
    }

    /// Two of them want the same CPU.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "this is about threads")]
    fn waiting_for_a_cpu_is_seen() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let started = Instant::now();
        let _here = runtime.enter();
        let scheduler = Scheduler::new(1);
        let _workers = scheduler.start(2);
        let both = [(); 2].map(|()| Arc::new(Spent::default()));
        for spent in &both {
            let own = spent.clone();
            let work = async move {
                loop {
                    std::thread::sleep(Duration::from_millis(2));
                    own.waits_for(Input);
                    pass_turn().await;
                }
            };
            drop(scheduler.spawn(work, Arc::default(), spent.clone()));
        }
        std::thread::sleep(Duration::from_millis(400));
        runtime.shutdown_background();
        let took = started.elapsed().as_secs_f64();
        for spent in both {
            let share = |a: Activity| spent.all()[a as usize].1.as_secs_f64() / took;
            assert!(share(Busy) > 0.2, "{:?}", spent.all());
            assert!(share(Cpu) > 0.2, "{:?}", spent.all());
            assert_eq!(share(Input), 0.0);
        }
    }
}
