//! Time, chance and the record of what has happened.

use std::fmt;
use std::future::Future;
use std::hash::{DefaultHasher, Hasher};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use fastrand::Rng;
use slatedb_common::clock::{SystemClock, SystemClockTicker};
use tokio::time::Instant;

/// When the simulated world begins, in seconds since 1970.
const EPOCH: i64 = 1_800_000_000;

pub struct Sim {
    start: Instant,
    rng: Mutex<Rng>,
    trace: Mutex<Trace>,
    calm: AtomicBool,
    verbose: bool,
    /// Things that must never happen.
    failures: Mutex<Vec<String>>,
}

#[derive(Default)]
struct Trace {
    hasher: DefaultHasher,
    steps: u64,
}

impl Sim {
    /// Has to be called inside of the runtime of the run.
    pub fn new(seed: u64) -> Arc<Self> {
        Arc::new(Sim {
            start: Instant::now(),
            rng: Mutex::new(Rng::with_seed(seed)),
            trace: Mutex::default(),
            calm: AtomicBool::new(false),
            verbose: std::env::var_os("SIM_TRACE").is_some(),
            failures: Mutex::default(),
        })
    }

    pub fn dice(&self) -> MutexGuard<'_, Rng> {
        self.rng.lock().expect("no panics while it is locked")
    }

    /// Whether something happens that has this probability. Nothing bad happens any more when it is calm.
    pub fn fault(&self, probability: f64) -> bool {
        !self.calm.load(Relaxed) && self.dice().f64() < probability
    }

    /// Ends all faults.
    pub fn calm(&self) {
        self.calm.store(true, Relaxed);
    }

    /// How long something takes: mostly around `typical`, and sometimes a lot longer.
    pub fn delay(&self, typical: Duration) -> Duration {
        let slow = self.fault(0.01);
        let factor = match slow {
            true => self.dice().f64() * 100.0,
            false => 0.2 + self.dice().f64() * 1.6,
        };
        typical.mul_f64(factor)
    }

    pub fn fail(&self, what: String) {
        self.log(format_args!("FAILURE {what}"));
        self.failures.lock().expect("no panics here").push(what);
    }

    pub fn failures(&self) -> Vec<String> {
        self.failures.lock().expect("no panics here").clone()
    }

    pub fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }

    /// Milliseconds since 1970.
    pub fn now_ms(&self) -> i64 {
        EPOCH * 1000 + self.elapsed().as_millis() as i64
    }

    /// Remembers a step, so that two runs can be compared.
    pub fn log(&self, step: fmt::Arguments<'_>) {
        let line = format!("{:>9.3} {step}", self.elapsed().as_secs_f64());
        if self.verbose {
            eprintln!("{line}");
        }
        let mut trace = self.trace.lock().expect("no panics while it is locked");
        trace.hasher.write(line.as_bytes());
        trace.steps += 1;
    }

    /// The same for something that is too much for the log.
    pub fn note(&self, bytes: &[u8]) {
        let nanos = self.elapsed().as_nanos() as u64;
        let mut trace = self.trace.lock().expect("no panics while it is locked");
        trace.hasher.write_u64(nanos);
        trace.hasher.write(bytes);
    }

    /// Number of steps, and a hash of all of them.
    pub fn trace(&self) -> (u64, u64) {
        let trace = self.trace.lock().expect("no panics while it is locked");
        (trace.steps, trace.hasher.finish())
    }

    pub fn clock(self: &Arc<Self>) -> Arc<dyn SystemClock> {
        self.clock_that_is(0)
    }

    /// A clock that is ahead by some milliseconds, or behind.
    pub fn clock_that_is(self: &Arc<Self>, ahead: i64) -> Arc<dyn SystemClock> {
        let ahead = TimeDelta::milliseconds(ahead);
        Arc::new(Clock(self.start, ahead))
    }
}

/// The clock for SlateDB.
#[derive(Debug)]
struct Clock(Instant, TimeDelta);

impl SystemClock for Clock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(EPOCH, 0).expect("in range") + self.0.elapsed() + self.1
    }

    fn sleep<'a>(&'a self, d: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(tokio::time::sleep(d))
    }

    fn ticker<'a>(&'a self, d: Duration) -> SystemClockTicker<'a> {
        SystemClockTicker::new(self, d)
    }
}
