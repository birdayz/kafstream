//! The producer of a task, and who may use it.
//!
//! Between two checkpoints, the task and its functions send with it. While a checkpoint ends the transaction, nothing of the next
//! one can be sent, so everybody else has to wait for it.

use std::sync::Arc;

use anyhow::Context;
use kafka_client::producer::Producer;
use tokio::sync::{MappedMutexGuard, Mutex, MutexGuard, OwnedMutexGuard};

use crate::Result;
use crate::output::Batches;

#[derive(Clone)]
pub(crate) struct Exit(Arc<Mutex<Option<Producer>>>);

impl Exit {
    pub fn new(producer: Producer) -> Self {
        Exit(Arc::new(Mutex::new(Some(producer))))
    }

    pub fn is_open(&self) -> bool {
        self.take().is_some()
    }

    /// Between checkpoints. A cancelled wait for a broker just releases the lock.
    pub fn take(&self) -> Option<MappedMutexGuard<'_, Producer>> {
        MutexGuard::try_map(self.0.try_lock().ok()?, Option::as_mut).ok()
    }

    /// Take the producer out until the commit succeeds (C-4). On any error, panic or cancellation the
    /// slot stays empty. An unanswered commit could still publish anything sent with the same producer.
    pub fn checkpoint(&self) -> Result<(Producer, OwnedMutexGuard<Option<Producer>>)> {
        let mut slot = self
            .0
            .clone()
            .try_lock_owned()
            .context("checkpoint already running")?;
        let producer = slot.take().context("the last checkpoint failed")?;
        Ok((producer, slot))
    }

    /// Sends results, and waits until all of them are on their way.
    pub async fn send(&self, batches: Batches) -> Result<()> {
        let mut slot = self.0.lock().await;
        let producer = slot
            .as_mut()
            .context("the checkpoint failed while waiting to send")?;
        batches.send(producer).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use kafka_client::client::Client;
    use kafka_client::compression::KafkaCompression;
    use kafka_client::producer::OffsetCommit;

    use super::*;

    #[tokio::test]
    #[ignore = "needs Kafka or Redpanda"]
    async fn a_failed_commit_does_not_let_waiting_senders_through() -> Result<()> {
        let client = Client::connect(&std::env::var("KAFKA_BROKERS")?, "test").await?;
        let id = format!("commit-{}", std::time::UNIX_EPOCH.elapsed()?.as_nanos());
        let producer = || {
            Producer::transactional(
                client.clone(),
                &id,
                Duration::from_secs(30),
                KafkaCompression::None,
            )
        };
        let exit = Exit::new(producer().await?);
        let (mut committing, slot) = exit.checkpoint()?;
        // Even a send with no batches needs the producer, but cannot fail for a broker error of its own.
        let mut waiting = std::pin::pin!(exit.send(Batches(vec![])));
        assert!(futures::poll!(&mut waiting).is_pending());
        let _successor = producer().await?;
        let offset = OffsetCommit {
            topic: &id,
            partition: 0,
            offset: 1,
            metadata: "",
        };
        assert!(committing.commit(&id, &[offset]).await.is_err());
        drop((committing, slot));
        assert!(
            tokio::time::timeout(Duration::from_secs(5), waiting)
                .await?
                .is_err()
        );
        assert!(!exit.is_open());
        assert!(exit.take().is_none());
        Ok(())
    }
}
