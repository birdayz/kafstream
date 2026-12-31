//! The machine of an instance, and what can happen to it.

use std::collections::BTreeSet;
use std::sync::Mutex;

use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Health {
    Up,
    Hanging,
    /// The process is gone, and the system closes its connections.
    Killed,
    /// Nobody gets to know anything.
    PoweredOff,
}

struct Status {
    health: Health,
    /// Brokers that cannot be reached.
    cut: BTreeSet<i32>,
}

pub struct Host {
    pub name: String,
    status: Mutex<Status>,
    changed: Notify,
}

impl Host {
    pub fn new(name: String) -> Self {
        let status = Status {
            health: Health::Up,
            cut: BTreeSet::new(),
        };
        Host {
            name,
            status: Mutex::new(status),
            changed: Notify::new(),
        }
    }

    pub fn health(&self) -> Health {
        self.status.lock().unwrap().health
    }

    pub fn set(&self, health: Health) {
        self.status.lock().unwrap().health = health;
        self.changed.notify_waiters();
    }

    pub fn cut(&self, broker: i32) {
        self.status.lock().unwrap().cut.insert(broker);
        self.changed.notify_waiters();
    }

    pub fn mend(&self) {
        self.status.lock().unwrap().cut.clear();
        self.changed.notify_waiters();
    }

    async fn wait(&self, ready: impl Fn(&Status) -> bool) {
        loop {
            // Listen before looking. Unlike watch, Notify wakes everyone in the order they came (D-1).
            let changed = self.changed.notified();
            if ready(&self.status.lock().unwrap()) {
                return;
            }
            changed.await;
        }
    }

    /// Waits until something can get in or out: right away, when the host goes on, or never.
    pub async fn pass(&self) {
        self.wait(|s| s.health == Health::Up).await;
    }

    pub async fn pass_to(&self, broker: i32) {
        self.wait(|s| s.health == Health::Up && !s.cut.contains(&broker))
            .await;
    }

    pub async fn without_power(&self) {
        self.wait(|s| s.health == Health::PoweredOff).await;
    }

    pub async fn killed(&self) {
        self.wait(|s| s.health == Health::Killed).await;
    }
}
