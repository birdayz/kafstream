//! What tasks do all the time, and what limits the application (X-9 and X-10 in `docs/spec`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::task::{Wake, Waker};
use std::time::Duration;

use futures::task::AtomicWaker;
use parking_lot::Mutex;
use tokio::time::Instant;

use crate::app::Stats;
use crate::{Result, TaskId};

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
    /// Calls of `map_async` are open.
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

/// What a task did in the last minute.
#[derive(Debug, Clone)]
struct Minute {
    id: TaskId,
    records: u64,
    lag: i64,
    times: Times,
}

impl Minute {
    /// 1 if it did nothing else.
    fn share(&self, of: Activity) -> f64 {
        let all: Duration = self.times.iter().sum();
        self.times[of as usize].as_secs_f64() / all.as_secs_f64().max(1e-9)
    }
}

const EVERY: Duration = Duration::from_secs(60);

/// Says what limits the application, if there is something. That is about those tasks that need more than 10 seconds for what
/// is already there.
fn limit(tasks: &[Minute]) -> Option<String> {
    let is_behind = |t: &&Minute| t.lag as u64 > t.records / 6;
    let behind: Vec<_> = tasks.iter().filter(is_behind).collect();
    let worst = behind.iter().max_by_key(|t| t.lag)?;
    let percent = |share: f64| (share * 100.0).round();
    let who = match behind.len() {
        1 => format!("{} is {} records behind", worst.id, worst.lag),
        n => format!(
            "{n} tasks are behind, {} the most with {} records",
            worst.id, worst.lag
        ),
    };
    // This one decides when all of it is done.
    let (id, busy, cpu) = (&worst.id, worst.share(Busy), worst.share(Cpu));
    if cpu > 0.2 && cpu > busy / 4.0 {
        // Then its one CPU is full.
        let faster = 1.0 / busy.max(0.01);
        return Some(format!(
            "{who}. {id} waits for a CPU {}% of the time: more CPUs or more instances make this task up to \
             {faster:.1} times as fast",
            percent(cpu)
        ));
    }
    let waits = [State, Calls, Output, Memory, Input];
    let most = waits
        .into_iter()
        .max_by(|a, b| worst.share(*a).total_cmp(&worst.share(*b)))?;
    if busy >= worst.share(most) {
        return Some(format!(
            "{who}. {id} is busy {}% of the time, and a task cannot use more than one CPU: more instances do not make it \
             faster, only more partitions or less work for each record",
            percent(busy)
        ));
    }
    let what = match most {
        State => "for state from object storage",
        Calls => "for the calls of map_async",
        Output => "until its output is taken",
        Memory => "because the memory is almost full",
        _ => "for records from Kafka",
    };
    let share = percent(worst.share(most));
    Some(format!("{who}. {id} waits {what} {share}% of the time"))
}

/// Writes it to the log once per minute.
pub(crate) async fn watch(stats: Arc<Stats>) -> Result<()> {
    let mut before = BTreeMap::<TaskId, (u64, Times)>::new();
    loop {
        tokio::time::sleep(EVERY).await;
        let mut minutes = Vec::new();
        let mut now = BTreeMap::new();
        for (id, t) in stats.tasks.lock().iter() {
            let (records, times) = (t.input.load(Relaxed), t.spent.all().map(|(_, s)| s));
            now.insert(id.clone(), (records, times));
            if !t.running.load(Relaxed) {
                continue;
            }
            let (records0, times0) = before.get(id).copied().unwrap_or_default();
            minutes.push(Minute {
                id: id.clone(),
                records: records - records0,
                lag: t.lag(),
                times: std::array::from_fn(|i| times[i] - times0[i]),
            });
        }
        before = now;
        if let Some(limit) = limit(&minutes) {
            tracing::info!("{limit}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::world::Cpus;

    fn minute(partition: i32, records: u64, lag: i64, times: &[(Activity, u64)]) -> Minute {
        let mut all = Times::default();
        for (a, percent) in times {
            all[*a as usize] = EVERY * *percent as u32 / 100;
        }
        let id = TaskId {
            sub: "orders".into(),
            partition,
        };
        Minute {
            id,
            records,
            lag,
            times: all,
        }
    }

    #[test]
    fn says_what_would_help() {
        let calm = minute(0, 6000, 900, &[(Busy, 97), (Idle, 3)]);
        assert_eq!(limit(std::slice::from_ref(&calm)), None);
        let hot = minute(17, 6000, 50_000, &[(Busy, 97), (Cpu, 1), (Input, 2)]);
        let said = limit(&[calm.clone(), hot.clone()]).unwrap();
        assert!(said.starts_with("orders/17 is 50000 records behind. orders/17 is busy 97%"));
        assert!(
            said.contains("more instances do not make it faster"),
            "{said}"
        );
        // The others wait for a CPU, but it is the last one that is done.
        let mut tasks = vec![hot];
        for p in 0..10 {
            tasks.push(minute(p, 6000, 5000, &[(Busy, 40), (Cpu, 60)]));
        }
        let said = limit(&tasks).unwrap();
        assert!(said.starts_with("11 tasks are behind, orders/17 the most"));
        assert!(
            said.contains("more instances do not make it faster"),
            "{said}"
        );
        // One that is almost full gets nothing out of ten instances.
        let waits = minute(45, 6000, 50_000, &[(Busy, 59), (Cpu, 41)]);
        let said = limit(&[waits]).unwrap();
        assert!(said.contains("orders/45 waits for a CPU 41%"), "{said}");
        assert!(said.ends_with("up to 1.7 times as fast"), "{said}");
        let calls = minute(1, 10, 100, &[(Busy, 5), (Calls, 80), (State, 15)]);
        let said = limit(&[calls]).unwrap();
        assert!(said.ends_with("orders/1 waits for the calls of map_async 80% of the time"));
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
