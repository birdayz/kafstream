//! What tasks do all the time (X-9 in `docs/spec`).

use std::sync::Arc;
use std::task::{Wake, Waker};
use std::time::Duration;

use futures::task::AtomicWaker;
use parking_lot::Mutex;
use tokio::time::Instant;

/// What a task does, or what it waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Activity {
    /// Takes over from whoever had it before.
    Start,
    /// Runs, in functions of the application or for them.
    Busy,
    /// Could run, but others have the CPUs.
    Cpu,
    /// Loads entries that are not in memory.
    State,
    /// Calls of `map_async` are open, or a function waits for something of its own.
    Calls,
    /// Kafka or another system has not taken what it sends.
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
    /// It was woken while it was running, so it goes on right after.
    again: bool,
    /// What it waits for when it stops running.
    reason: Activity,
    times: Times,
}

impl Default for Spent {
    fn default() -> Self {
        Spent(Mutex::new(Now {
            does: None,
            since: Instant::now(),
            again: false,
            reason: Start,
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

impl Spent {
    pub fn waits_for(&self, reason: Activity) {
        self.0.lock().reason = reason;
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

/// Notes when a future runs, and when it could.
pub(crate) struct Bell {
    ring: Arc<Ring>,
    waker: Waker,
}

struct Ring {
    spent: Arc<Spent>,
    waker: AtomicWaker,
}

impl Wake for Ring {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut now = self.spent.0.lock();
        match now.does {
            Some(Busy) => now.again = true,
            Some(Cpu) | None => {}
            Some(_) => now.goes_on_with(Some(Cpu)),
        }
        drop(now);
        self.waker.wake();
    }
}

impl Bell {
    pub fn new(spent: Arc<Spent>) -> Self {
        spent.waits_for(Start);
        let ring = Arc::new(Ring {
            spent,
            waker: AtomicWaker::new(),
        });
        let waker = ring.clone().into();
        Bell { ring, waker }
    }

    /// Before it runs. It has to be polled with the waker that this returns.
    pub fn starts(&self, waker: &Waker) -> Waker {
        self.ring.waker.register(waker);
        let mut now = self.ring.spent.0.lock();
        now.again = false;
        now.goes_on_with(Some(Busy));
        self.waker.clone()
    }

    pub fn waits_for_a_cpu(&self) {
        self.ring.spent.0.lock().goes_on_with(Some(Cpu));
    }

    pub fn pauses(&self) {
        let mut now = self.ring.spent.0.lock();
        let next = if now.again { Cpu } else { now.reason };
        now.goes_on_with(Some(next));
    }
}

impl Drop for Bell {
    fn drop(&mut self) {
        self.ring.spent.0.lock().goes_on_with(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::world::Cpus;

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
        let cpus = Cpus::new(1);
        let running = tokio::spawn(cpus.share(work, spent.clone()));
        let is = |expected: &[(Activity, u64)]| {
            for (a, s) in spent.all() {
                let e = expected.iter().find(|(e, _)| *e == a).map_or(0, |e| e.1);
                assert_eq!(s.as_secs_f64().round() as u64, e, "{a:?}");
            }
        };
        tokio::time::sleep(Duration::from_secs(20)).await;
        let all = [(Start, 1), (State, 7), (Calls, 3), (Idle, 4), (Output, 5)];
        is(&all);
        running.abort();
        let _ = running.await;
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
        let cpus = Cpus::new(2);
        cpus.limit(1);
        let both = [(); 2].map(|()| Arc::new(Spent::default()));
        for spent in &both {
            let own = spent.clone();
            let work = async move {
                loop {
                    std::thread::sleep(Duration::from_millis(2));
                    // Tokio wakes it only when the thread has nothing else to do.
                    own.waits_for(Cpu);
                    tokio::task::yield_now().await;
                }
            };
            runtime.spawn(cpus.share(work, spent.clone()));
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
