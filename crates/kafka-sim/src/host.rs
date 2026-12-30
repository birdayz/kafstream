//! The machine of an instance, and what can happen to it.

use std::collections::BTreeSet;

use tokio::sync::watch;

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
    status: watch::Sender<Status>,
}

impl Host {
    pub fn new(name: String) -> Self {
        let status = Status {
            health: Health::Up,
            cut: BTreeSet::new(),
        };
        Host {
            name,
            status: watch::Sender::new(status),
        }
    }

    pub fn health(&self) -> Health {
        self.status.borrow().health
    }

    pub fn set(&self, health: Health) {
        self.status.send_modify(|s| s.health = health);
    }

    pub fn cut(&self, broker: i32) {
        self.status.send_modify(|s| s.cut.extend([broker]));
    }

    pub fn mend(&self) {
        self.status.send_modify(|s| s.cut.clear());
    }

    async fn wait(&self, ready: impl Fn(&Status) -> bool) {
        let mut status = self.status.subscribe();
        // The sender lives as long as `self`.
        let _ = status.wait_for(ready).await;
    }

    /// Waits until something can get in or out: right away, when the host goes on, or never.
    pub async fn pass(&self) {
        self.wait(|s| s.health == Health::Up).await;
    }

    pub async fn pass_to(&self, broker: i32) {
        self.wait(|s| s.health == Health::Up && !s.cut.contains(&broker))
            .await;
    }

    pub async fn killed(&self) {
        self.wait(|s| s.health == Health::Killed).await;
    }
}
