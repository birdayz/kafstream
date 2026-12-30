//! The producer of a task, and who may use it.
//!
//! Between two checkpoints, the task and its functions send with it. While a checkpoint ends the transaction, nothing of the next
//! one can be sent, so everybody else has to wait for it.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use kafka_client::producer::Producer;
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::Result;
use crate::output::Batches;

pub(crate) struct Exit {
    producer: Mutex<Option<Producer>>,
    back: Notify,
}

impl Exit {
    pub fn new(producer: Producer) -> Arc<Self> {
        Arc::new(Exit {
            producer: Mutex::new(Some(producer)),
            back: Notify::new(),
        })
    }

    /// Whether nobody has it.
    pub fn is_open(&self) -> bool {
        self.producer.lock().is_some()
    }

    /// If nobody else has it.
    pub fn take(self: &Arc<Self>) -> Option<Loan> {
        let producer = self.producer.lock().take()?;
        Some(Loan {
            producer: Some(producer),
            exit: self.clone(),
        })
    }

    /// Sends results, and waits until all of them are on their way.
    pub async fn send(self: &Arc<Self>, batches: Batches) -> Result<()> {
        loop {
            if let Some(mut producer) = self.take() {
                return batches.send(&mut producer).await;
            }
            self.back.notified().await;
        }
    }
}

/// The producer goes back when this is dropped, also after an error. Then the task fails anyway.
pub(crate) struct Loan {
    producer: Option<Producer>,
    exit: Arc<Exit>,
}

impl Deref for Loan {
    type Target = Producer;

    fn deref(&self) -> &Producer {
        self.producer.as_ref().expect("there until it is dropped")
    }
}

impl DerefMut for Loan {
    fn deref_mut(&mut self) -> &mut Producer {
        self.producer.as_mut().expect("there until it is dropped")
    }
}

impl Drop for Loan {
    fn drop(&mut self) {
        *self.exit.producer.lock() = self.producer.take();
        self.exit.back.notify_one();
    }
}
