//! The tokio side of the admin client: it connects, sends and waits, and passes what happens to the [`Driver`].

use std::marker::PhantomData;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use kafka_protocol::error::ResponseError;
use kafka_protocol::protocol::{Decodable, HeaderVersion, Request};
use tokio::time::Instant;

use super::driver::{self, Driver, Due, Node, Reply, Route, Scope};
use super::{Admin, Results};
use crate::client::{Lane, To};
use crate::conn::Conn;
use crate::{Error, Result, TopicPartition};

/// A response that is still on its way.
pub(crate) type Answer<T> = BoxFuture<'static, Result<T>>;

/// The keys that a request has gone out for, and its response.
pub(crate) type Sent<K, T> = (Vec<K>, Answer<T>);

/// Sends a request with the highest version of `versions` that the broker has as well. `build` learns which one that is.
pub(crate) fn start<R>(
    conn: &Conn,
    versions: RangeInclusive<i16>,
    timeout: Duration,
    build: impl FnOnce(i16) -> R,
) -> Result<(i16, Answer<R::Response>)>
where
    R: Request,
    R::Response: Decodable + HeaderVersion + Send + 'static,
{
    let version = conn.version_in::<R>(versions)?;
    let reply = conn.start(&build(version), version, timeout)?;
    Ok((version, Box::pin(reply.recv())))
}

/// The requests of one kind of call. Java: `AdminApiHandler`.
pub(crate) trait Api: Send {
    type Key: Ord + Clone + Send + Sync + 'static;
    type Value: Send + 'static;
    type Response: Send + 'static;

    fn route(&self, key: &Self::Key) -> Route;

    /// Sends the request to `node` for `keys`, or for the first of them that fit into one. Says for which.
    fn send(
        &mut self,
        conn: &Conn,
        node: Node,
        keys: &[Self::Key],
        timeout: Duration,
    ) -> Result<Sent<Self::Key, Self::Response>>;

    /// An error is about the request as a whole.
    fn receive(
        &mut self,
        node: Node,
        keys: &[Self::Key],
        response: Self::Response,
    ) -> Result<Reply<Self::Key, Self::Value>>;

    /// The broker cannot take the request.
    fn unsupported(&mut self, keys: &[Self::Key], error: Error) -> Reply<Self::Key, Self::Value> {
        Reply {
            done: keys
                .iter()
                .map(|k| (k.clone(), Err(error.clone())))
                .collect(),
            ..Default::default()
        }
    }

    /// Whether a topic that the broker does not know may still appear.
    fn tolerate_unknown_topics(&self) -> bool {
        true
    }
}

/// An [`Api`] with one request for all keys that go to the same broker.
pub(crate) struct Call<K, V, R, F, B, P> {
    route: F,
    versions: RangeInclusive<i16>,
    build: B,
    parse: P,
    types: PhantomData<fn(K, R) -> V>,
}

impl<K, V, R, F, B, P> Call<K, V, R, F, B, P>
where
    R: Request,
    F: Fn(&K) -> Route,
    B: FnMut(&[K], i16, Duration) -> R,
    P: FnMut(Node, &[K], R::Response) -> Result<Reply<K, V>>,
{
    pub fn new(route: F, versions: RangeInclusive<i16>, build: B, parse: P) -> Self {
        Call {
            route,
            versions,
            build,
            parse,
            types: PhantomData,
        }
    }
}

impl<K, V, R, F, B, P> Api for Call<K, V, R, F, B, P>
where
    K: Ord + Clone + Send + Sync + 'static,
    V: Send + 'static,
    R: Request,
    R::Response: Decodable + HeaderVersion + Send + 'static,
    F: Fn(&K) -> Route + Send,
    B: FnMut(&[K], i16, Duration) -> R + Send,
    P: FnMut(Node, &[K], R::Response) -> Result<Reply<K, V>> + Send,
{
    type Key = K;
    type Value = V;
    type Response = R::Response;

    fn route(&self, key: &K) -> Route {
        (self.route)(key)
    }

    fn send(
        &mut self,
        conn: &Conn,
        _: Node,
        keys: &[K],
        timeout: Duration,
    ) -> Result<Sent<K, R::Response>> {
        let build = &mut self.build;
        let (_, answer) = start(conn, self.versions.clone(), timeout, |v| {
            build(keys, v, timeout)
        })?;
        Ok((keys.to_vec(), answer))
    }

    fn receive(&mut self, node: Node, keys: &[K], response: R::Response) -> Result<Reply<K, V>> {
        (self.parse)(node, keys, response)
    }
}

enum Step<K, T> {
    Connected(Due<K>, Result<Arc<Conn>>),
    Answered(Scope, Vec<K>, Result<T>),
    Located(Scope, Vec<K>, Result<Vec<(K, Result<i32>)>>),
}

fn destination(scope: &Scope) -> To<'static> {
    match scope {
        Scope::Node(Node::Controller) => To::Controller,
        Scope::Node(Node::Broker(id)) => To::Broker(*id),
        _ => To::Any,
    }
}

impl Admin {
    /// Runs a call until each key has a result, or its time is over.
    pub(crate) async fn run<A: Api>(
        &self,
        api: A,
        keys: impl IntoIterator<Item = A::Key>,
    ) -> Results<A::Key, A::Value> {
        self.run_with_limit(api, keys, None).await
    }

    pub(super) async fn run_with_limit<A: Api>(
        &self,
        mut api: A,
        keys: impl IntoIterator<Item = A::Key>,
        retries: Option<u32>,
    ) -> Results<A::Key, A::Value> {
        let now = Instant::now();
        let config = self.client.config();
        let request_timeout = config.request_timeout;
        let deadline = now + self.call_timeout();
        let keys: Vec<(A::Key, Route)> = keys
            .into_iter()
            .map(|k| {
                let route = api.route(&k);
                (k, route)
            })
            .collect();
        let client = self.client.clone();
        let mut driver: Driver<A::Key, A::Value> =
            Driver::new(keys, now, deadline, move |n| client.retry_backoff(n));
        driver.limit_retries(retries);
        {
            let leaders = self.leaders.lock();
            driver.known(|p| leaders.get(p).copied());
        }
        let mut waiting: FuturesUnordered<BoxFuture<'_, Step<A::Key, A::Response>>> =
            FuturesUnordered::new();
        loop {
            driver.expire(Instant::now());
            for due in driver.poll() {
                waiting.push(Box::pin(async move {
                    tokio::time::sleep_until(due.not_before).await;
                    let conn = self
                        .client
                        .conn_to(destination(&due.scope), Lane::Control)
                        .await;
                    Step::Connected(due, conn)
                }));
            }
            if driver.is_done() {
                break;
            }
            let step = tokio::select! {
                biased;
                Some(step) = waiting.next() => step,
                _ = tokio::time::sleep_until(deadline) => continue,
            };
            let now = Instant::now();
            // At least a little, so that a request that is sent right at the end has time to fail by itself.
            let timeout = request_timeout
                .min(deadline.saturating_duration_since(now))
                .max(Duration::from_millis(1));
            match step {
                Step::Connected(due, Err(e)) => {
                    // The broker may have joined since the last metadata reply.
                    if matches!(due.scope, Scope::Node(Node::Broker(_)))
                        && e.code() == Some(ResponseError::LeaderNotAvailable)
                    {
                        self.client.request_metadata(&[]);
                        self.forget_leaders(&driver, &due.keys);
                        driver.retry_lookup(&due.keys, now);
                    }
                    self.client.failed(destination(&due.scope), &e);
                    driver.failed(&due.scope, &due.keys, e, now);
                }
                Step::Connected(due, Ok(conn)) => {
                    let Due { scope, keys, .. } = due;
                    let sent = match &scope {
                        Scope::Leaders => {
                            let tolerate = api.tolerate_unknown_topics();
                            find_leaders(&driver, &conn, scope.clone(), &keys, tolerate, timeout)
                        }
                        Scope::Coordinators(kind) => {
                            find_coordinators(&driver, &conn, scope.clone(), &keys, *kind, timeout)
                        }
                        Scope::Coordinator(kind, _) => {
                            find_coordinators(&driver, &conn, scope.clone(), &keys, *kind, timeout)
                        }
                        Scope::Node(node) => {
                            api.send(&conn, *node, &keys, timeout)
                                .map(|(taken, answer)| {
                                    let scope = scope.clone();
                                    Box::pin(
                                        async move { Step::Answered(scope, taken, answer.await) },
                                    ) as BoxFuture<'_, _>
                                })
                        }
                    };
                    match sent {
                        Ok(sent) => waiting.push(sent),
                        Err(Error::UnsupportedVersion(_))
                            if matches!(scope, Scope::Coordinators(_)) =>
                        {
                            driver.unbatch(&scope)
                        }
                        Err(e @ Error::UnsupportedVersion(_)) => {
                            if matches!(scope, Scope::Node(_)) {
                                let reply = api.unsupported(&keys, e);
                                driver.replied(&scope, &keys, reply, now);
                            } else {
                                driver.failed(&scope, &keys, e, now);
                            }
                        }
                        Err(e) => driver.failed(&scope, &keys, e, now),
                    }
                }
                Step::Located(scope, keys, Ok(found)) => {
                    let mut leaders = self.leaders.lock();
                    for (key, result) in &found {
                        if let Some(Route::Leader(partition)) = driver.route(key) {
                            match result {
                                Ok(leader) => leaders.insert(partition.clone(), *leader),
                                Err(_) => leaders.remove(partition),
                            };
                        }
                    }
                    drop(leaders);
                    driver.found(&scope, &keys, found, now);
                }
                Step::Located(scope, keys, Err(e)) => driver.failed(&scope, &keys, e, now),
                Step::Answered(scope, keys, result) => {
                    let Scope::Node(node) = scope else {
                        continue;
                    };
                    let reply = result.and_then(|r| api.receive(node, &keys, r));
                    match reply {
                        Ok(reply) => {
                            self.forget_leaders(&driver, &reply.unmap);
                            driver.replied(&scope, &keys, reply, now);
                        }
                        Err(e @ Error::UnsupportedVersion(_)) => {
                            let reply = api.unsupported(&keys, e);
                            driver.replied(&scope, &keys, reply, now);
                        }
                        Err(e) => {
                            self.client.failed(destination(&scope), &e);
                            self.forget_leaders(&driver, &keys);
                            driver.failed(&scope, &keys, e, now);
                        }
                    }
                }
            }
        }
        driver.into_results()
    }

    fn forget_leaders<K: Ord + Clone, V>(&self, driver: &Driver<K, V>, keys: &[K]) {
        let mut leaders = self.leaders.lock();
        for key in keys {
            if let Some(Route::Leader(partition)) = driver.route(key) {
                leaders.remove(partition);
            }
        }
    }

    /// A call with a single result. `parse` returns an error of its own for what is to be tried again if it can be,
    /// and the result inside for what is final, as Java has it.
    pub(crate) async fn one<V, R>(
        &self,
        route: Route,
        versions: RangeInclusive<i16>,
        build: impl FnMut(i16, Duration) -> R + Send,
        parse: impl FnMut(R::Response) -> Result<Result<V>> + Send,
    ) -> Result<V>
    where
        V: Send + 'static,
        R: Request,
        R::Response: Decodable + HeaderVersion + Send + 'static,
    {
        self.one_with_limit(None, route, versions, build, parse)
            .await
    }

    pub(super) async fn one_with_limit<V, R>(
        &self,
        retries: Option<u32>,
        route: Route,
        versions: RangeInclusive<i16>,
        mut build: impl FnMut(i16, Duration) -> R + Send,
        mut parse: impl FnMut(R::Response) -> Result<Result<V>> + Send,
    ) -> Result<V>
    where
        V: Send + 'static,
        R: Request,
        R::Response: Decodable + HeaderVersion + Send + 'static,
    {
        let call = Call::new(
            |_: &()| route.clone(),
            versions,
            |_: &[()], v, t| build(v, t),
            |_, _: &[()], r| {
                Ok(Reply {
                    done: vec![((), parse(r)?)],
                    ..Default::default()
                })
            },
        );
        single(self.run_with_limit(call, [()], retries).await)
    }
}

pub(crate) fn single<V>(results: Results<(), V>) -> Result<V> {
    let missing = || Error::protocol("no result");
    results
        .into_values()
        .next()
        .unwrap_or_else(|| Err(missing()))
}

fn find_leaders<'a, K, V, T>(
    driver: &Driver<K, V>,
    conn: &Conn,
    scope: Scope,
    keys: &[K],
    tolerate_unknown: bool,
    timeout: Duration,
) -> Result<BoxFuture<'a, Step<K, T>>>
where
    K: Ord + Clone + Send + 'a,
    T: Send + 'a,
{
    let partitions: Vec<(K, TopicPartition)> = keys
        .iter()
        .filter_map(|k| match driver.route(k) {
            Some(Route::Leader(p)) => Some((k.clone(), p.clone())),
            _ => None,
        })
        .collect();
    let request = driver::leaders_request(partitions.iter().map(|(_, p)| p.clone()));
    let (_, answer) = start(conn, 4..=12, timeout, |_| request)?;
    let keys = keys.to_vec();
    Ok(Box::pin(async move {
        let found = answer
            .await
            .map(|r| driver::leaders(&partitions, &r, tolerate_unknown));
        Step::Located(scope, keys, found)
    }))
}

fn find_coordinators<'a, K, V, T>(
    driver: &Driver<K, V>,
    conn: &Conn,
    scope: Scope,
    keys: &[K],
    kind: i8,
    timeout: Duration,
) -> Result<BoxFuture<'a, Step<K, T>>>
where
    K: Ord + Clone + Send + 'a,
    T: Send + 'a,
{
    let ids: Vec<(K, String)> = keys
        .iter()
        .filter_map(|k| match driver.route(k) {
            Some(Route::Coordinator(_, id)) => Some((k.clone(), id.clone())),
            _ => None,
        })
        .collect();
    let versions = match scope {
        Scope::Coordinators(_) => 4..=6,
        // Before version 1 there are no coordinators of transactions.
        _ => i16::from(kind != 0)..=3,
    };
    let (version, answer) = start(conn, versions, timeout, |version| {
        driver::coordinators_request(&ids, kind, version)
    })?;
    let keys = keys.to_vec();
    Ok(Box::pin(async move {
        let found = answer
            .await
            .map(|r| driver::coordinators(&ids, &r, version));
        Step::Located(scope, keys, found)
    }))
}
