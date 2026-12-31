//! Does what the plan says: sends requests, and waits for answers, new leaders and the time.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::messages::{
    FetchRequest, FetchResponse, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse,
};
use tokio::time::Instant;

use super::plan::{Check, Cluster, Hints, Known, Leader, NEWEST, Plan, SLOTS, check_request};
use super::{FetchConfig, Shared};
use crate::client::{Client, Interest, Lane, To};
use crate::metadata::{Metadata, Node};
use crate::{Error, Result};

impl Cluster for Metadata {
    fn partition(&self, topic: &str, partition: i32) -> Option<Known> {
        let p = Metadata::partition(self, topic, partition)?;
        Some(Known {
            leader: Leader {
                broker: p.leader,
                epoch: p.epoch,
            },
            topic_id: self.topic_id(topic).unwrap_or_default(),
        })
    }

    fn is_online(&self, broker: i32, topic: &str, partition: i32) -> bool {
        self.replica(topic, partition, broker).is_some()
    }
}

pub(super) fn plan(client: &Client, config: FetchConfig) -> Plan {
    let of = client.config();
    Plan::new(
        config,
        of.retry_backoff,
        of.metadata_max_age,
        client.metadata(),
    )
}

/// Until all handles are gone.
pub(super) async fn run(client: Client, shared: Arc<Shared>) {
    let lanes: [Lane; SLOTS] = std::array::from_fn(|_| client.own_lane());
    let mut follow = client.follow(Interest::default());
    let mut topics = BTreeSet::new();
    let mut metadata = client.watch_metadata();
    let mut version = 0;
    // Dropping them at the end is enough to stop them.
    let mut calls: FuturesUnordered<BoxFuture<'static, ()>> = FuturesUnordered::new();
    while !shared.closed.load(Relaxed) {
        let cluster = metadata.borrow_and_update().clone();
        let todo = {
            let mut plan = shared.plan.lock();
            if cluster.version != version {
                version = cluster.version;
                plan.learn(cluster);
            }
            if !plan.topics().eq(&topics) {
                topics = plan.topics().cloned().collect();
            }
            plan.todo(Instant::now())
        };
        // Does nothing if they are the same.
        follow.set(Interest::topics(&topics));
        if !todo.refresh.is_empty() {
            let stale: Vec<&str> = todo.refresh.iter().map(|t| &**t).collect();
            client.request_metadata(&stale);
        }
        for (broker, slot) in todo.fetches {
            let (client, shared) = (client.clone(), shared.clone());
            calls.push(Box::pin(fetch(client, shared, broker, slot, lanes[slot])));
        }
        for (broker, checks) in todo.checks {
            let (client, shared) = (client.clone(), shared.clone());
            calls.push(Box::pin(async move {
                let result = ask_leader(&client, broker, &checks).await;
                let now = Instant::now();
                shared.plan.lock().checked(checks, result, now);
            }));
        }
        let timer = async {
            match todo.wake_at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = shared.wake.notified() => {}
            Some(()) = calls.next() => {}
            Ok(()) = metadata.changed() => {}
            () = timer => {}
        }
    }
    drop(calls);
    drop(follow);
    close(&client, &shared, lanes[0]).await;
    lanes.into_iter().for_each(|lane| client.close_lane(lane));
}

async fn fetch(client: Client, shared: Arc<Shared>, broker: i32, slot: usize, lane: Lane) {
    let request = async {
        let conn = client.conn(broker, lane).await?;
        let version = conn.version_in::<FetchRequest>(4..=NEWEST)?;
        // Only now, because a lot can have changed while it connected.
        let request = shared.plan.lock().request(broker, slot, version);
        let Some((request, version)) = request else {
            return Ok(None);
        };
        let wait = Duration::from_millis(request.max_wait_ms.max(0) as u64);
        let timeout = client.config().request_timeout + wait;
        conn.start(&request, version, timeout)?
            .recv()
            .await
            .map(Some)
    };
    let result: Result<Option<FetchResponse>> = request.await;
    if let Err(e) = &result {
        client.failed(To::Broker(broker), e);
    }
    if let Some(result) = result.transpose() {
        let hints = shared
            .plan
            .lock()
            .answer(broker, slot, result, Instant::now());
        tell(&client, hints);
    }
}

/// Everybody can use what the answer says about new leaders.
fn tell(client: &Client, hints: Hints) {
    if hints.leaders.is_empty() {
        return;
    }
    let leaders = hints
        .leaders
        .iter()
        .map(|(t, p, id, e)| (&**t, *p, *id, *e));
    let nodes = hints.nodes.iter().filter_map(|n| {
        let port = u16::try_from(n.port).ok()?;
        let rack = n.rack.as_ref().map(|r| r.as_str());
        Some(Node::new(n.node_id.0, &n.host, port, rack))
    });
    client.update_leaders(&leaders.collect::<Vec<_>>(), &nodes.collect::<Vec<_>>());
}

/// `None` if the broker is too old. Before version 3, it wants the rights of another broker.
async fn ask_leader(
    client: &Client,
    broker: i32,
    checks: &[Check],
) -> Result<Option<OffsetForLeaderEpochResponse>> {
    let ask = async {
        let conn = client.conn(broker, Lane::Control).await?;
        let version = match conn.version_in::<OffsetForLeaderEpochRequest>(3..=4) {
            Err(Error::UnsupportedVersion(_)) => return Ok(None),
            version => version?,
        };
        let timeout = client.config().request_timeout;
        let reply = conn.start(&check_request(checks), version, timeout)?;
        reply.recv().await.map(Some)
    };
    ask.await
        .inspect_err(|e| client.failed(To::Broker(broker), e))
}

/// Lets the brokers forget our sessions, if they can be reached. They would do that by themselves, but much later, and until
/// then others may not get one.
async fn close(client: &Client, shared: &Shared, lane: Lane) {
    let sessions = shared.plan.lock().close();
    let replies = sessions.into_iter().filter_map(|(broker, request)| {
        // The first place is always the first one that is taken, so if there is a connection, it is here.
        let conn = client.ready_conn(broker, lane)?;
        let version = conn.version_in::<FetchRequest>(7..=NEWEST).ok()?;
        let timeout = client.config().request_timeout;
        conn.start(&request, version, timeout).ok()
    });
    let replies = futures::future::join_all(replies.map(|r| r.recv()));
    let _ = tokio::time::timeout(Duration::from_secs(1), replies).await;
}
