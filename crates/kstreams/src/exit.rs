//! The producer of a task, and who may use it.
//!
//! Between two checkpoints, the task and its functions send with it. While a checkpoint ends the transaction, nothing of the next
//! one can be sent, so everybody else has to wait for it.

use std::sync::Arc;

use anyhow::Context;
use kafka_client::producer::{OffsetCommit, Producer};
use tokio::sync::{MappedMutexGuard, Mutex, MutexGuard, OwnedMutexGuard};

use crate::Result;
use crate::output::Batches;

#[derive(Clone)]
pub(crate) struct Exit(Arc<Mutex<Option<Producer>>>);

pub(crate) type Committing = (Producer, OwnedMutexGuard<Option<Producer>>);

/// The waiting task must collect the checkpoint's own error.
#[derive(Debug)]
pub(crate) struct CheckpointFailed;

impl std::fmt::Display for CheckpointFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the checkpoint failed while waiting to send")
    }
}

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
    pub fn checkpoint(&self, waits: &crate::state::Waits) -> Result<Committing> {
        waits.check()?;
        let mut slot = self
            .0
            .clone()
            .try_lock_owned()
            .context("checkpoint already running")?;
        let producer = slot.take().context("the last checkpoint failed")?;
        Ok((producer, slot))
    }

    /// Only a confirmed commit makes the producer available again (C-4).
    pub async fn commit(
        (mut producer, mut slot): Committing,
        group: &str,
        offsets: &[OffsetCommit<'_>],
    ) -> Result<()> {
        producer.commit(group, offsets).await?;
        *slot = Some(producer);
        Ok(())
    }

    /// Sends results, and waits until all of them are on their way.
    pub async fn send(&self, batches: Batches) -> Result<()> {
        let mut slot = self.0.lock().await;
        let producer = slot.as_mut().context(CheckpointFailed)?;
        batches.send(producer).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use kafka_client::client::Client;
    use kafka_client::compression::KafkaCompression;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_send_fails_the_attempt() -> Result<()> {
        use crate::output::{Output, Way};
        use crate::{
            Context, OnError, PartitionOf, Processor, Record, State, Stores, TickContext, Topic,
            Topology,
        };

        #[derive(Stores)]
        struct Fields {
            n: State<u64>,
        }
        struct Cancel;
        impl Processor for Cancel {
            type State = Fields;
            type Key = String;
            type In = u64;
            type Out = String;

            fn tick_every(&self) -> Option<Duration> {
                Some(Duration::from_secs(1))
            }

            async fn process(
                &self,
                _: &mut Fields,
                r: Record<String, u64>,
                cx: &mut Context<'_, String>,
            ) -> Result<()> {
                for _ in 0..7 {
                    cx.send("x".repeat(480 << 10)).await;
                }
                assert!(futures::poll!(Box::pin(cx.send("x".repeat(480 << 10)))).is_pending());
                anyhow::ensure!(r.value == 1, "user timeout");
                Ok(())
            }

            async fn on_tick(
                &self,
                _: &mut PartitionOf<Fields>,
                cx: &mut TickContext<'_, String, String>,
            ) -> Result<()> {
                for _ in 0..7 {
                    cx.send("k".into(), "x".repeat(480 << 10)).await;
                }
                assert!(
                    futures::poll!(Box::pin(cx.send("k".into(), "x".repeat(480 << 10))))
                        .is_pending()
                );
                Ok(())
            }
        }
        let t = Topology::new("app");
        t.on_error(OnError::Skip);
        t.stream(Topic::<String, u64>::new("in"))
            .process_with(Cancel)
            .to(Topic::new("out"));
        let subs = t.subs()?;
        for (tick, value) in [(false, 1u64), (false, 2), (true, 1)] {
            let mut graph = (subs[0].processor)(0);
            graph.set_schemas(&Arc::new(crate::avro::Schemas::own()));
            let exit = Exit(Arc::default());
            // As in checkpoint(): the producer is out of the slot and the checkpoint holds the lock.
            let _slot = exit.0.lock().await;
            let waits = Arc::<crate::state::Waits>::default();
            let way = Way {
                exit: exit.clone(),
                counts: Arc::new(crate::telemetry::TaskStats::new(&[])),
                waits: waits.clone(),
            };
            let mut out = Output::new([("out".into(), 1)])
                .with_early(0, [true].into_iter())
                .with_exit(way);
            let run = async {
                if tick {
                    graph.tick(0, 1, &mut out).await?;
                } else {
                    let r = kafka_client::records::Record {
                        offset: 0,
                        timestamp: 0,
                        key: Some(b"k"),
                        value: Some(&value.to_be_bytes()),
                        headers: Default::default(),
                    };
                    graph.prefetch(0, &r)?;
                    graph
                        .stores()
                        .into_iter()
                        .for_each(|s| drop(s.take_wanted()));
                    assert!(graph.process(0, &r, &mut out)?);
                    graph.settle(0, &r, &mut out).await?;
                }
                Ok(())
            };
            let err = tokio::time::timeout(Duration::from_secs(1), waits.unless_failed(run))
                .await?
                .unwrap_err();
            assert!(format!("{err:#}").contains("cancelled"), "{err:#}");
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_wait_cannot_be_ignored() {
        let exit = Exit(Arc::default());
        for checkpoint in [true, false] {
            let waits = crate::state::Waits::default();
            let work = async {
                // The lock is free, but there is no producer. Drop the failed wait and go on in this poll.
                let error = exit.send(Batches(vec![])).await.unwrap_err();
                assert!(futures::poll!(Box::pin(waits.fail(error))).is_pending());
                if checkpoint {
                    let failure = exit.checkpoint(&waits).err().expect("checkpoint must fail");
                    assert!(failure.is::<CheckpointFailed>());
                    return Err(failure);
                }
                Ok(())
            };
            assert!(
                waits
                    .unless_failed(work)
                    .await
                    .unwrap_err()
                    .is::<CheckpointFailed>()
            );
        }
    }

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
        let committing = exit.checkpoint(&Default::default())?;
        // Even a send with no batches needs the producer, but cannot fail for a broker error of its own.
        let mut waiting = std::pin::pin!(exit.send(Batches(vec![])));
        assert!(futures::poll!(&mut waiting).is_pending());
        let _successor = producer().await?;
        let checkpoint = tokio::spawn(async move {
            let offset = OffsetCommit {
                topic: &id,
                partition: 0,
                offset: 1,
                metadata: "",
            };
            Exit::commit(committing, &id, &[offset]).await?;
            Ok(())
        });
        let failure = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await?
            .unwrap_err();
        let cause = crate::task::checkpoint_error(failure, &mut Some(checkpoint)).await;
        let error = cause
            .downcast_ref::<kafka_client::Error>()
            .context("lost the commit failure")?;
        assert!(error.is_fenced(), "{cause:#}");
        assert!(!exit.is_open());
        assert!(exit.take().is_none());
        Ok(())
    }
}
