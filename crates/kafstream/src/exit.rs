//! A task's transactional producer and, for L-1, a second one for ordinary results.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use kafka_client::producer::{OffsetCommit, Producer};
use tokio::sync::{MappedMutexGuard, Mutex, MutexGuard, OwnedMutexGuard};
use tokio::time::Instant;

use crate::Result;
use crate::output::Batches;

#[derive(Clone, Default)]
pub(crate) struct Exit {
    transaction: Arc<Mutex<Option<Producer>>>,
    ordinary: Option<Arc<Ordinary>>,
}

struct Ordinary {
    producer: Mutex<Producer>,
    // Never held across an await. Only the holder of the transactional producer updates this.
    lease: parking_lot::Mutex<Lease>,
    local_renewal: bool,
}

struct Lease {
    until: Option<Instant>,
    last: Arc<Snapshot>,
}

/// The exact positions and metadata to repeat between checkpoints. Never the live task's state.
pub(crate) struct Snapshot {
    pub group: String,
    pub partition: i32,
    pub positions: Vec<(String, i64, String)>,
}

impl Snapshot {
    fn activate(&mut self) {
        for (_, _, metadata) in &mut self.positions {
            debug_assert!(metadata.starts_with("t2:") || crate::time::active(metadata));
            metadata.replace_range(..2, "t3");
        }
    }

    async fn commit(&self, producer: &mut Producer) -> Result<Instant> {
        let offsets: Vec<_> = self
            .positions
            .iter()
            .map(|(topic, offset, metadata)| OffsetCommit {
                topic,
                partition: self.partition,
                offset: *offset,
                metadata,
            })
            .collect();
        // A late success must not buy another three seconds (L-4).
        let until = Instant::now() + Duration::from_secs(3);
        producer.commit(&self.group, &offsets).await?;
        Ok(until)
    }
}

pub(crate) struct Committing {
    pub producer: Producer,
    slot: OwnedMutexGuard<Option<Producer>>,
    ordinary: Option<Arc<Ordinary>>,
}

impl Committing {
    /// Restore the producer only on success. A failed or cancelled commit leaves the slot empty (C-4).
    pub async fn commit(mut self, mut snapshot: Snapshot) -> Result<()> {
        if self.ordinary.is_some() {
            snapshot.activate();
        }
        let until = snapshot.commit(&mut self.producer).await?;
        if let Some(ordinary) = self.ordinary {
            *ordinary.lease.lock() = Lease {
                until: Some(until),
                last: Arc::new(snapshot),
            };
        }
        *self.slot = Some(self.producer);
        Ok(())
    }
}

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
        Exit {
            transaction: Arc::new(Mutex::new(Some(producer))),
            ordinary: None,
        }
    }

    pub fn with_ordinary(
        mut self,
        producer: Producer,
        mut last: Snapshot,
        local_renewal: bool,
    ) -> Self {
        last.activate();
        self.ordinary = Some(Arc::new(Ordinary {
            producer: Mutex::new(producer),
            local_renewal,
            lease: parking_lot::Mutex::new(Lease {
                until: None,
                last: Arc::new(last),
            }),
        }));
        self
    }

    pub fn is_open(&self) -> bool {
        self.take().is_some()
    }

    pub fn transaction(&self) -> Option<MappedMutexGuard<'_, Producer>> {
        MutexGuard::try_map(self.transaction.try_lock().ok()?, Option::as_mut).ok()
    }

    /// Ordinary results can leave while the checkpoint is writing.
    pub fn take(&self) -> Option<MappedMutexGuard<'_, Producer>> {
        match &self.ordinary {
            Some(ordinary) => Some(MutexGuard::map(ordinary.producer.try_lock().ok()?, |p| p)),
            None => self.transaction(),
        }
    }

    pub fn checkpoint(&self, waits: &crate::state::Waits) -> Result<Committing> {
        waits.check()?;
        let mut slot = self
            .transaction
            .clone()
            .try_lock_owned()
            .context("checkpoint already running")?;
        let producer = slot.take().context("the last checkpoint failed")?;
        Ok(Committing {
            producer,
            slot,
            ordinary: self.ordinary.clone(),
        })
    }

    /// Only the sender holds the ordinary producer. The checkpoint never needs it after taking
    /// the transactional slot, so a sender can wait for that slot to renew, also inside a callback.
    pub async fn deadline(&self) -> Result<Instant> {
        let ordinary = self.ordinary.as_ref().expect("ordinary send");
        // Allow time to send rather than handing the client a nearly expired deadline.
        let usable = || {
            ordinary
                .lease
                .lock()
                .until
                .filter(|end| *end > Instant::now() + Duration::from_secs(1))
        };
        if let Some(end) = usable() {
            return Ok(end);
        }
        let mut slot = self.transaction.lock().await;
        // The checkpoint we waited for may itself have granted a new lease.
        if let Some(end) = usable() {
            return Ok(end);
        }
        let mut producer = slot.take().context(CheckpointFailed)?;
        let last = ordinary.lease.lock().last.clone();
        let until = if ordinary.local_renewal && self.began() {
            Instant::now() + Duration::from_secs(3)
        } else {
            last.commit(&mut producer).await?
        };
        ordinary.lease.lock().until = Some(until);
        *slot = Some(producer);
        anyhow::ensure!(
            Instant::now() < until,
            "send lease expired while committing"
        );
        Ok(until)
    }

    pub fn independent(&self) -> bool {
        self.ordinary.is_some()
    }

    pub fn began(&self) -> bool {
        self.ordinary
            .as_ref()
            .is_some_and(|o| o.lease.lock().until.is_some())
    }

    /// A final checkpoint may say nobody is sending only after this producer is sealed (L-5).
    pub async fn flush(&mut self, last: bool) -> Result<()> {
        if let Some(ordinary) = &self.ordinary {
            let mut producer = ordinary.producer.lock().await;
            producer.flush().await?;
            if last {
                producer.seal()?;
            }
        }
        if last {
            self.ordinary = None;
        }
        Ok(())
    }

    pub async fn send(&self, batches: Batches) -> Result<()> {
        if let Some(ordinary) = &self.ordinary {
            let mut producer = ordinary.producer.lock().await;
            return batches.send_via(&mut producer, Some(self)).await;
        }
        let mut slot = self.transaction.lock().await;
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
            type In<'a> = u64;
            type Out = String;

            fn tick_every(&self) -> Option<Duration> {
                Some(Duration::from_secs(1))
            }

            async fn process(
                &self,
                _: &mut Fields,
                r: Record<String, Self::In<'_>>,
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
            let exit = Exit::default();
            // As in checkpoint(): the producer is out of the slot and the checkpoint holds the lock.
            let _slot = exit.transaction.lock().await;
            let waits = Arc::<crate::state::Waits>::default();
            let way = Way {
                exit: exit.clone(),
                counts: Arc::new(crate::telemetry::TaskStats::new(&[])),
                waits: waits.clone(),
            };
            let mut out = Output::new([("out".into(), 1)])
                .with_early(0, false, [true].into_iter())
                .with_exit(way);
            let run = async {
                if tick {
                    graph.tick(0, 1, usize::MAX, &mut out).await?;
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
        let exit = Exit::default();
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
        // With transaction v2 Kafka checks the topic before checking the producer epoch.
        client.create_topic(&id, 1, 1, &[]).await?;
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
        let topic = id.clone();
        let checkpoint = tokio::spawn(async move {
            let snapshot = Snapshot {
                positions: vec![(id.clone(), 1, String::new())],
                group: id,
                partition: 0,
            };
            committing.commit(snapshot).await?;
            Ok(())
        });
        let failure = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await?
            .unwrap_err();
        let cause = crate::task::checkpoint_error(failure, &mut Some(checkpoint)).await;
        client.delete_topic(&topic).await?;
        let error = cause
            .downcast_ref::<kafka_client::Error>()
            .context("lost the commit failure")?;
        assert!(error.is_fenced(), "{cause:#}");
        assert!(!exit.is_open());
        assert!(exit.take().is_none());
        Ok(())
    }
}
