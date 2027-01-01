//! The task around [`Core`]: sends what it orders, and tells it what comes back.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
use kafka_protocol::messages::{
    ConsumerGroupHeartbeatRequest, HeartbeatRequest, JoinGroupRequest, LeaveGroupRequest,
    MetadataRequest, OffsetCommitRequest, OffsetFetchRequest, SyncGroupRequest,
};
use kafka_protocol::protocol::Request;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

use super::core::{Answer, Core, Job, Order, Topic, Topics};
use super::{IsolationLevel, OffsetReset, Position};
use crate::client::{Client, Coordinator, Interest, Lane, To};
use crate::conn::{Conn, Reply};
use crate::metadata::Metadata;
use crate::offsets::{FoundOffset, OffsetSpec};
use crate::{Error, Result};

/// What the task and the [`Consumer`](super::Consumer) share.
pub(super) struct Shared {
    pub core: Mutex<Core>,
    /// The task should look at it.
    pub task: Notify,
    /// The application should.
    pub application: Notify,
    /// The task has ended.
    pub ended: Notify,
}

impl Shared {
    pub fn new(core: Core) -> Self {
        Shared {
            core: Mutex::new(core),
            task: Notify::new(),
            application: Notify::new(),
            ended: Notify::new(),
        }
    }
}

enum Done {
    Answer(u64, Result<Answer>),
    Connected(u64, Result<Arc<Conn>>),
}

type Running = FuturesUnordered<BoxFuture<'static, Done>>;

struct Driver {
    client: Client,
    group: Option<String>,
    lane: Lane,
    isolation: IsolationLevel,
    request_timeout: Duration,
    auto_create: bool,
    /// To the coordinator.
    conn: Option<Arc<Conn>>,
    running: Running,
}

pub(super) async fn run(client: Client, shared: Arc<Shared>) {
    let (mut driver, mut interest) = {
        let core = shared.core.lock();
        let driver = Driver {
            lane: client.own_lane(),
            client: client.clone(),
            group: core.config.group_id.clone(),
            isolation: core.config.isolation_level,
            request_timeout: core.times.request_timeout,
            auto_create: core.config.allow_auto_create_topics,
            conn: None,
            running: Running::new(),
        };
        (driver, core.interest())
    };
    let mut errors = client.watch_metadata_errors();
    let mut follow = client.follow(driver.interest(interest.as_ref()));
    let mut metadata = client.watch_metadata();
    // subscribe() can precede this task. A new watch considers the cached snapshot seen,
    // and following an already known topic does not request another update.
    metadata.mark_changed();
    // Something has happened that the application may have waited for.
    let mut news = false;
    let mut changes = 0;
    loop {
        let (jobs, wake_at, wanted, is_known, is_closed) = {
            let mut core = shared.core.lock();
            let now = Instant::now();
            core.advance(now);
            let jobs = {
                let picture = metadata.borrow();
                core.jobs(|(topic, p)| picture.partition(topic, *p)?.leader)
            };
            let is_known = core.is_coordinator_known();
            let closed = core.is_closed(now);
            news |= core.has_event();
            let wanted = (core.subscriptions.changes() != changes).then(|| {
                changes = core.subscriptions.changes();
                core.interest()
            });
            (jobs, core.wake_at(now), wanted, is_known, closed)
        };
        if std::mem::take(&mut news) {
            shared.application.notify_one();
        }
        if !is_known {
            driver.forget_coordinator();
        }
        if let Some(wanted) = wanted
            && wanted != interest
        {
            follow.set(driver.interest(wanted.as_ref()));
            interest = wanted;
            // What we know already may be enough.
            metadata.mark_changed();
        }
        for job in jobs {
            driver.start(job, interest.as_ref());
        }
        if is_closed {
            break;
        }
        let sleep = async {
            match wake_at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            Some(done) = driver.running.next() => {
                let (id, result) = match done {
                    Done::Answer(id, result) => (id, result),
                    Done::Connected(id, Ok(conn)) => {
                        driver.conn = Some(conn);
                        (id, Ok(Answer::Coordinator))
                    }
                    Done::Connected(id, Err(error)) => (id, Err(error)),
                };
                shared.core.lock().answer(id, Instant::now(), result);
                news = true;
            }
            Ok(()) = metadata.changed() => {
                let picture = metadata.borrow_and_update().clone();
                let mut core = shared.core.lock();
                let topics = topics_of(&picture, core.interest().as_ref());
                core.on_topics(topics);
            }
            Ok(()) = errors.changed() => {
                let failure = errors.borrow_and_update().clone();
                if let Some(error) = failure {
                    let picture = metadata.borrow().clone();
                    shared.core.lock().metadata_failed(error, |(topic, p)| {
                        picture.leader(topic, *p).is_some()
                    });
                }
            }
            () = shared.task.notified() => {}
            () = sleep => {}
        }
    }
    client.close_lane(driver.lane);
    shared.ended.notify_one();
}

impl Driver {
    fn interest(&self, topics: Option<&BTreeSet<String>>) -> Interest {
        match topics {
            Some(topics) => Interest::topics(topics).auto_create(self.auto_create),
            None => Interest::all(),
        }
    }

    fn coordinator<'a>(&self, group: &'a str) -> To<'a> {
        To::Coordinator(Coordinator::Group, group)
    }

    /// The one that we have is not the right one, or does not answer.
    fn forget_coordinator(&mut self) {
        if let (Some(conn), Some(group)) = (self.conn.take(), &self.group) {
            // Nobody else uses it, and whoever waits for an answer hears that there will be none.
            conn.close();
            let error = Error::broker("coordinator", ResponseError::NotCoordinator);
            self.client.failed(self.coordinator(group), &error);
        }
    }

    fn start(&mut self, job: Job, topics: Option<&BTreeSet<String>>) {
        let id = job.id;
        let client = self.client.clone();
        match job.order {
            Order::FindCoordinator => {
                let (group, lane) = (self.group.clone().unwrap_or_default(), self.lane);
                self.running.push(Box::pin(async move {
                    let to = To::Coordinator(Coordinator::Group, &group);
                    let conn = client.conn_to(to, lane).await;
                    if let Err(error) = &conn {
                        client.failed(to, error);
                    }
                    Done::Connected(id, conn)
                }));
            }
            Order::Refresh => {
                let topics = topics.cloned();
                self.answer(id, async move {
                    let picture = match &topics {
                        Some(topics) => {
                            let names: Vec<&str> = topics.iter().map(String::as_str).collect();
                            client.update_metadata(&names).await?
                        }
                        None => client.update_all_metadata().await?,
                    };
                    Ok(Answer::Topics(topics_of(&picture, topics.as_ref())))
                });
            }
            Order::Join(request, timeout) => {
                self.ask(id, &request, timeout, fit_join, |_, resp| {
                    Ok(Answer::Join(resp))
                });
            }
            Order::Sync(request) => self.ask_soon(id, &request, fit_sync, Answer::Sync),
            Order::Heartbeat(request) => {
                self.ask_soon(id, &request, fit_heartbeat, Answer::Heartbeat);
            }
            Order::Leave(request) => self.ask_soon(id, &request, fit_leave, |_| Answer::Leave),
            Order::DescribeGroup(request) => {
                self.ask_soon(id, &request, |_, _| Ok(()), Answer::DescribeGroup);
            }
            Order::ModernHeartbeat(request) => {
                self.ask_soon(id, &request, fit_modern, Answer::ModernHeartbeat);
            }
            Order::Commit(request) => self.ask_soon(id, &request, fit_commit, Answer::Commit),
            Order::FetchOffsets(request) => {
                let group = request.groups[0].group_id.clone();
                let timeout = self.request_timeout;
                self.ask(id, &request, timeout, fit_fetch, move |version, resp| {
                    crate::client::offset_fetch::group(version, resp, group)
                        .map(Answer::FetchOffsets)
                });
            }
            Order::Reset(None, asked) => {
                let timeout = self.request_timeout;
                self.answer(id, async move {
                    let topics: Vec<_> = asked.keys().map(|(topic, _)| topic.as_str()).collect();
                    let picture = tokio::time::timeout(timeout, client.update_metadata(&topics))
                        .await
                        .map_err(|_| Error::Timeout("reset metadata"))??;
                    let known = asked.into_keys().filter(|(topic, p)| {
                        picture
                            .partition(topic, *p)
                            .is_some_and(|p| p.leader.is_some())
                    });
                    Ok(Answer::ResetLeaders(known.collect()))
                });
            }
            Order::Reset(Some(broker), asked) => {
                let (isolation, timeout) = (self.isolation, self.request_timeout);
                self.answer(id, async move {
                    let now = client.now_ms();
                    let asked: Vec<_> = asked
                        .iter()
                        .map(|((topic, p), reset)| (topic.as_str(), *p, spec(*reset, now)))
                        .collect();
                    client
                        .reset_offsets(broker, &asked, isolation, timeout)
                        .await
                        .map(positions)
                });
            }
            Order::EndOffset((topic, p)) => {
                let (isolation, timeout) = (self.isolation, self.request_timeout);
                self.answer(id, async move {
                    let asked = [(topic.as_str(), p, OffsetSpec::Latest)];
                    client
                        .offsets(&asked, isolation, Some(timeout))
                        .await
                        .map(positions)
                });
            }
            Order::Resolve(topics) => {
                self.answer(id, async move { resolve(&client, topics).await });
            }
        }
    }

    fn answer(&mut self, id: u64, f: impl Future<Output = Result<Answer>> + Send + 'static) {
        self.running
            .push(Box::pin(async move { Done::Answer(id, f.await) }));
    }

    fn ask_soon<R: Request + Clone>(
        &mut self,
        id: u64,
        request: &R,
        fit: impl FnOnce(&mut R, i16) -> Result<()>,
        answer: impl FnOnce(R::Response) -> Answer + Send + 'static,
    ) where
        R::Response: Send + 'static,
    {
        self.ask(id, request, self.request_timeout, fit, move |_, resp| {
            Ok(answer(resp))
        });
    }

    /// Writes a request for the coordinator right now, so that they arrive in the order of the calls. `fit` makes it one that
    /// this version can say.
    fn ask<R: Request + Clone>(
        &mut self,
        id: u64,
        request: &R,
        timeout: Duration,
        fit: impl FnOnce(&mut R, i16) -> Result<()>,
        answer: impl FnOnce(i16, R::Response) -> Result<Answer> + Send + 'static,
    ) where
        R::Response: Send + 'static,
    {
        let start = || -> Result<(i16, Reply<R::Response>)> {
            let conn = self.conn.as_ref().ok_or(Error::Closed)?;
            // The newer ones name topics by their IDs, which we do not always have.
            let version = conn.version_in::<R>(0..=newest::<R>())?;
            let mut request = request.clone();
            fit(&mut request, version)?;
            Ok((version, conn.start(&request, version, timeout)?))
        };
        let reply = start();
        self.answer(id, async move {
            let (version, reply) = reply?;
            answer(version, reply.recv().await?)
        });
    }
}

fn newest<R: Request>() -> i16 {
    match R::KEY {
        OffsetCommitRequest::KEY | OffsetFetchRequest::KEY => 9,
        _ => i16::MAX,
    }
}

// What older brokers do not understand. Java leaves out the same, or fails.

fn needs_static(is_static: bool, version: i16, since: i16) -> Result<()> {
    match is_static && version < since {
        true => Err(Error::UnsupportedVersion(
            "the broker does not support static members (group.instance.id)".into(),
        )),
        false => Ok(()),
    }
}

fn fit_join(request: &mut JoinGroupRequest, version: i16) -> Result<()> {
    if version < 8 {
        request.reason = None;
    }
    if version < 1 {
        request.rebalance_timeout_ms = -1;
    }
    needs_static(request.group_instance_id.is_some(), version, 5)
}

fn fit_sync(request: &mut SyncGroupRequest, version: i16) -> Result<()> {
    if version < 5 {
        request.protocol_type = None;
        request.protocol_name = None;
    }
    needs_static(request.group_instance_id.is_some(), version, 3)
}

fn fit_heartbeat(request: &mut HeartbeatRequest, version: i16) -> Result<()> {
    needs_static(request.group_instance_id.is_some(), version, 3)
}

fn fit_leave(request: &mut LeaveGroupRequest, version: i16) -> Result<()> {
    if version < 5 {
        request.members.iter_mut().for_each(|m| m.reason = None);
    }
    if version < 3
        && let Some(member) = request.members.pop()
    {
        request.member_id = member.member_id;
    }
    Ok(())
}

fn fit_commit(request: &mut OffsetCommitRequest, version: i16) -> Result<()> {
    if version < 6 {
        let partitions = request.topics.iter_mut().flat_map(|t| &mut t.partitions);
        partitions.for_each(|p| p.committed_leader_epoch = -1);
    }
    needs_static(request.group_instance_id.is_some(), version, 7)
}

fn fit_modern(request: &mut ConsumerGroupHeartbeatRequest, version: i16) -> Result<()> {
    match version < 1 && request.subscribed_topic_regex.is_some() {
        true => Err(Error::UnsupportedVersion(
            "the broker cannot match patterns, that needs Kafka 4.1".into(),
        )),
        false => Ok(()),
    }
}

/// Before version 8, a request was for one group.
fn fit_fetch(request: &mut OffsetFetchRequest, version: i16) -> Result<()> {
    if version < 9 {
        for group in &mut request.groups {
            group.member_id = None;
            group.member_epoch = -1;
        }
    }
    if version < 8 {
        let group = std::mem::take(&mut request.groups).into_iter().next();
        let group = group.unwrap_or_default();
        request.group_id = group.group_id;
        let topics = group.topics.unwrap_or_default().into_iter().map(|t| {
            OffsetFetchRequestTopic::default()
                .with_name(t.name)
                .with_partition_indexes(t.partition_indexes)
        });
        request.topics = Some(topics.collect());
    }
    if version < 7 {
        // Offsets of open transactions are not seen then.
        request.require_stable = false;
    }
    Ok(())
}

fn positions(found: BTreeMap<(Arc<str>, i32), FoundOffset>) -> Answer {
    let positions = found.into_iter().map(|((topic, partition), found)| {
        // Java does not take the epoch either: it is checked against nothing.
        ((topic.to_string(), partition), Position::from(found.offset))
    });
    Answer::ListOffsets(positions.collect())
}

pub(super) fn spec(reset: OffsetReset, now_ms: i64) -> OffsetSpec {
    match reset {
        OffsetReset::Earliest => OffsetSpec::Earliest,
        OffsetReset::ByDuration(ago) => {
            let ago = i64::try_from(ago.as_millis()).unwrap_or(i64::MAX);
            OffsetSpec::Timestamp(now_ms.saturating_sub(ago).max(0))
        }
        // Nobody asks for `None`.
        OffsetReset::Latest | OffsetReset::None => OffsetSpec::Latest,
    }
}

async fn resolve(client: &Client, topics: Vec<Uuid>) -> Result<Answer> {
    let topics = topics.into_iter().map(|id| {
        MetadataRequestTopic::default()
            .with_topic_id(id)
            .with_name(None)
    });
    let request = MetadataRequest::default()
        .with_topics(Some(topics.collect()))
        .with_allow_auto_topic_creation(false);
    let resp = client.fetch_metadata(&request).await?;
    let names = resp.topics.into_iter().filter(|t| t.error_code == 0);
    let names = names.filter_map(|t| Some((t.topic_id, t.name?.0.to_string())));
    Ok(Answer::Resolve(names.collect()))
}

/// Those that we want to know about, as far as they are known.
pub(super) fn topics_of(metadata: &Metadata, wanted: Option<&BTreeSet<String>>) -> Topics {
    let topics = metadata.topics.iter();
    let topics = topics.filter(|(name, _)| wanted.is_none_or(|w| w.contains(&***name)));
    let topics = topics.map(|(name, topic)| {
        let racks = topic.partitions.iter().map(|p| {
            let nodes = p.replicas.iter().filter_map(|r| metadata.brokers.get(r));
            nodes
                .filter_map(|n| Some(n.rack.as_ref()?.to_string()))
                .collect()
        });
        let topic = Topic {
            id: topic.id,
            internal: topic.internal,
            error: topic.error,
            partitions: racks.collect(),
        };
        (name.to_string(), topic)
    });
    Topics(topics.collect::<BTreeMap<_, _>>())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: JoinGroupRequestTest.testRequestVersionCompatibilityFailBuild
    /// Java: SyncGroupRequestTest.testRequestVersionCompatibilityFailBuild
    /// Java: HeartbeatRequestTest.testRequestVersionCompatibilityFailBuild
    /// Java: OffsetCommitRequestTest.testVersionSupportForGroupInstanceId
    #[test]
    fn static_members_need_versions_that_carry_the_instance_id() {
        use kafka_protocol::protocol::{Decodable, Encodable, Message, StrBytes};

        macro_rules! check {
            ($request:ty, $fit:ident, $since:literal) => {
                for id in [None, Some(StrBytes::from_static_str("instance"))] {
                    let versions = <$request>::VERSIONS;
                    for v in versions.min..=versions.max {
                        let mut request = <$request>::default().with_group_instance_id(id.clone());
                        let result = $fit(&mut request, v);
                        if id.is_some() && v < $since {
                            assert!(
                                matches!(result, Err(Error::UnsupportedVersion(_))),
                                "{} v{v}",
                                stringify!($request)
                            );
                        } else {
                            result.unwrap();
                            let mut bytes = bytes::BytesMut::new();
                            request.encode(&mut bytes, v).unwrap();
                            let parsed = <$request>::decode(&mut bytes.freeze(), v).unwrap();
                            assert_eq!(
                                parsed.group_instance_id,
                                id,
                                "{} v{v}",
                                stringify!($request)
                            );
                        }
                    }
                }
            };
        }
        check!(JoinGroupRequest, fit_join, 5);
        check!(SyncGroupRequest, fit_sync, 3);
        check!(HeartbeatRequest, fit_heartbeat, 3);
        check!(OffsetCommitRequest, fit_commit, 7);
    }

    /// Whatever the version, a request can be written.
    #[test]
    fn requests_fit_to_every_version() {
        fn check<R: Request + Clone>(
            request: &R,
            fit: impl Fn(&mut R, i16) -> Result<()>,
            refused: std::ops::Range<i16>,
        ) {
            for version in R::VERSIONS.min..=R::VERSIONS.max.min(newest::<R>()) {
                let mut request = request.clone();
                let result = fit(&mut request, version);
                assert_eq!(result.is_err(), refused.contains(&version), "{version}");
                if result.is_ok() {
                    let mut out = bytes::BytesMut::new();
                    let written = request.encode(&mut out, version);
                    assert!(written.is_ok(), "{} {version}: {written:?}", R::KEY);
                }
            }
        }
        let config = |instance: Option<&str>| super::super::ConsumerConfig {
            group_instance_id: instance.map(Into::into),
            ..super::super::ConsumerConfig::group("g")
        };
        for instance in [None, Some("i")] {
            let refused = |since: i16| match instance {
                Some(_) => 0..since,
                None => 0..0,
            };
            for order in super::super::tests::all_requests(config(instance)) {
                match order {
                    Order::Join(r, _) => check(&r, fit_join, refused(5)),
                    Order::Sync(r) => check(&r, fit_sync, refused(3)),
                    Order::Leave(r) => check(&r, fit_leave, 0..0),
                    Order::Commit(r) => check(&r, fit_commit, refused(7)),
                    Order::FetchOffsets(r) => check(&r, fit_fetch, 0..0),
                    _ => {}
                }
            }
        }
    }
}
