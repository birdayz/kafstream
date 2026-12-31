//! One request, sent to whoever is in charge until it works.

use std::ops::RangeInclusive;
use std::time::Duration;

use kafka_protocol::protocol::Request;
use tokio::time::Instant;

use super::{Client, Coordinator, Lane};
use crate::conn::name_of;
use crate::error::check;
use crate::{Error, Result};

/// Who gets a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum To<'a> {
    /// The broker with the least to do.
    Any,
    Broker(i32),
    Controller,
    /// Of a partition.
    Leader(&'a str, i32),
    /// Of a group or a transactional ID.
    Coordinator(Coordinator, &'a str),
}

/// A request that is not sent yet, see [`Client::call`].
#[must_use = "it is not sent yet"]
pub struct Call<'a, R: Request, F, C> {
    client: &'a Client,
    to: To<'a>,
    request: F,
    check: C,
    versions: RangeInclusive<i16>,
    lane: Lane,
    request_timeout: Duration,
    timeout: Duration,
    once: bool,
    _request: std::marker::PhantomData<fn() -> R>,
}

impl Client {
    /// Sends any request, and tries again as the Java client does: with a new look for who is in charge if that has changed, after
    /// `retry.backoff.ms`, until `default.api.timeout.ms` is over.
    ///
    /// `request` gets the version that this broker and we know best, and is called for each attempt.
    ///
    /// ```no_run
    /// # use kafka_client::client::{Client, Coordinator, Lane, To};
    /// # use kafka_protocol::messages::{GroupId, HeartbeatRequest};
    /// # async fn f(client: Client, id: GroupId) -> kafka_client::Result<()> {
    /// let to = To::Coordinator(Coordinator::Group, "billing");
    /// let resp = client
    ///     .call(to, |_version| HeartbeatRequest::default().with_group_id(id.clone()))
    ///     .lane(Lane::Group)
    ///     .code(|resp| resp.error_code)
    ///     .send()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn call<'a, R: Request, F: Fn(i16) -> R>(
        &'a self,
        to: To<'a>,
        request: F,
    ) -> Call<'a, R, F, impl Fn(&R::Response) -> Result<()>> {
        Call {
            client: self,
            to,
            request,
            check: |_: &R::Response| Ok(()),
            versions: R::VERSIONS.min..=R::VERSIONS.max,
            lane: Lane::Control,
            request_timeout: self.config().request_timeout,
            timeout: self.config().default_api_timeout,
            once: false,
            _request: std::marker::PhantomData,
        }
    }
}

impl<'a, R, F, C> Call<'a, R, F, C>
where
    R: Request,
    R::Response: 'static,
    F: Fn(i16) -> R,
    C: Fn(&R::Response) -> Result<()>,
{
    /// The versions that `request` can make. The default is all of them.
    pub fn versions(self, versions: RangeInclusive<i16>) -> Self {
        Call { versions, ..self }
    }

    /// Which connection it takes. The default is [`Lane::Control`].
    pub fn lane(self, lane: Lane) -> Self {
        Call { lane, ..self }
    }

    /// Where the error code of the answer is. If there is one, it is tried again or is the result, depending on the code.
    pub fn code(
        self,
        code: impl Fn(&R::Response) -> i16,
    ) -> Call<'a, R, F, impl Fn(&R::Response) -> Result<()>> {
        self.check(move |resp| check(name_of::<R>(), code(resp)))
    }

    /// The same for answers that need more than that.
    pub fn check<D: Fn(&R::Response) -> Result<()>>(self, check: D) -> Call<'a, R, F, D> {
        Call {
            check,
            client: self.client,
            to: self.to,
            request: self.request,
            versions: self.versions,
            lane: self.lane,
            request_timeout: self.request_timeout,
            timeout: self.timeout,
            once: self.once,
            _request: self._request,
        }
    }

    /// For the answer to one attempt. The default is `request.timeout.ms`.
    pub fn request_timeout(self, request_timeout: Duration) -> Self {
        Call {
            request_timeout,
            ..self
        }
    }

    /// For everything together. The default is `default.api.timeout.ms`.
    pub fn timeout(self, timeout: Duration) -> Self {
        Call { timeout, ..self }
    }

    /// Only one attempt.
    pub fn once(self) -> Self {
        Call { once: true, ..self }
    }

    async fn attempt(&self) -> Result<(i16, R::Response)> {
        let conn = self.client.conn_to(self.to, self.lane).await?;
        let version = conn.version_in::<R>(self.versions.clone())?;
        let reply = conn.start(&(self.request)(version), version, self.request_timeout)?;
        let resp = reply.recv().await?;
        (self.check)(&resp)?;
        Ok((version, resp))
    }

    /// If it takes too long, the error is [`Error::GaveUp`] with what went wrong last.
    pub async fn send(self) -> Result<R::Response> {
        self.send_with(|_, resp| Ok(resp)).await
    }

    /// Interpret the reply with the version negotiated for this attempt, before deciding to retry.
    pub(super) async fn send_with<T>(
        self,
        read: impl Fn(i16, R::Response) -> Result<T>,
    ) -> Result<T> {
        let end = Instant::now() + self.timeout;
        let mut last = Error::Timeout(name_of::<R>());
        let mut failures = 0;
        loop {
            let Ok(result) = tokio::time::timeout_at(end, self.attempt()).await else {
                return Err(Error::GaveUp(last.into()));
            };
            let error = match result.and_then(|(version, resp)| read(version, resp)) {
                Ok(resp) => return Ok(resp),
                Err(e) => e,
            };
            self.client.failed(self.to, &error);
            if self.once || !error.is_retriable() {
                return Err(error);
            }
            let wait = self.client.retry_backoff(failures);
            if Instant::now() + wait >= end {
                return Err(Error::GaveUp(error.into()));
            }
            tracing::debug!("{} again in {wait:?}: {error}", name_of::<R>());
            last = error;
            failures += 1;
            tokio::time::sleep(wait).await;
        }
    }
}
