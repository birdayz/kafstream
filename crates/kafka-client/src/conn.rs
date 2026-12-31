//! One TCP connection to a broker, with pipelined requests.

use std::collections::{HashMap, VecDeque};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{ApiVersionsRequest, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::error::check;
use crate::network::{Network, ReadHalf, WriteHalf};
use crate::security::Security;
use crate::{Error, Result};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Protects against allocating whatever a corrupt length header asks for.
const MAX_FRAME: usize = 256 << 20;

struct Outgoing {
    id: i32,
    frame: Bytes,
    reply: oneshot::Sender<Bytes>,
}

/// Requests that are waiting for their response, in the order they were written.
#[derive(Default)]
struct Inflight {
    closed: bool,
    queue: VecDeque<(i32, oneshot::Sender<Bytes>)>,
}

impl Inflight {
    fn close(&mut self) {
        self.closed = true;
        // Dropping the senders makes every waiting `Reply` return `Closed`.
        self.queue.clear();
    }
}

/// Only the connection and its outstanding replies keep the socket open, never the loops themselves.
struct Loops([AbortHandle; 2]);

impl Loops {
    fn abort(&self) {
        self.0.iter().for_each(AbortHandle::abort);
    }
}

impl Drop for Loops {
    fn drop(&mut self) {
        self.abort();
    }
}

pub struct Conn {
    tx: mpsc::UnboundedSender<Outgoing>,
    inflight: Arc<Mutex<Inflight>>,
    client_id: StrBytes,
    next_id: AtomicI32,
    versions: HashMap<i16, (i16, i16)>,
    loops: Arc<Loops>,
    /// From here on, use another one: the broker closes this one when the login has expired.
    expires: Option<Instant>,
}

/// A response that is still on its way.
pub struct Reply<T> {
    _loops: Arc<Loops>,
    rx: oneshot::Receiver<Bytes>,
    version: i16,
    _response: PhantomData<fn() -> T>,
}

impl<T: Decodable + HeaderVersion> Reply<T> {
    pub async fn recv(self) -> Result<T> {
        let mut frame = self.rx.await.map_err(|_| Error::Closed)?;
        ResponseHeader::decode(&mut frame, T::header_version(self.version))
            .map_err(Error::protocol)?;
        T::decode(&mut frame, self.version).map_err(Error::protocol)
    }
}

impl Conn {
    pub async fn connect(
        network: &dyn Network,
        addr: &str,
        client_id: &str,
        security: &Security,
    ) -> Result<Self> {
        let connect = async {
            let (r, w) = network.connect(addr).await?;
            security.encrypt(addr, r, w).await
        };
        let (r, w) = tokio::time::timeout(CONNECT_TIMEOUT, connect)
            .await
            .map_err(|_| Error::Timeout("connect"))??;
        let inflight = Arc::new(Mutex::new(Inflight::default()));
        let (tx, rx) = mpsc::unbounded_channel();
        let write = tokio::spawn(write_loop(w, rx, inflight.clone()));
        let read = tokio::spawn(read_loop(r, inflight.clone()));
        let mut conn = Conn {
            tx,
            inflight,
            client_id: StrBytes::from_string(client_id.to_string()),
            next_id: AtomicI32::new(0),
            versions: HashMap::from([(ApiVersionsRequest::KEY, (0, 3))]),
            loops: Arc::new(Loops([write.abort_handle(), read.abort_handle()])),
            expires: None,
        };
        let req = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("kstreams-rs"))
            .with_client_software_version(StrBytes::from_static_str(env!("CARGO_PKG_VERSION")));
        let resp = tokio::time::timeout(CONNECT_TIMEOUT, conn.send(&req, 3)?.recv())
            .await
            .map_err(|_| Error::Timeout("ApiVersions"))??;
        check("ApiVersions", resp.error_code)?;
        conn.versions = resp
            .api_keys
            .iter()
            .map(|k| (k.api_key, (k.min_version, k.max_version)))
            .collect();
        let login = tokio::time::timeout(CONNECT_TIMEOUT, security.log_in(&conn));
        let lifetime = login.await.map_err(|_| Error::Timeout("login"))??;
        // Not at the last moment, because requests that were sent before have to be answered.
        conn.expires = lifetime.map(|l| Instant::now() + l.mul_f64(0.8));
        Ok(conn)
    }

    pub fn is_closed(&self) -> bool {
        self.inflight.lock().closed
    }

    /// Whether new requests can use it.
    pub fn is_usable(&self) -> bool {
        !self.is_closed() && self.expires.is_none_or(|at| Instant::now() < at)
    }

    /// Ends the connection. Whoever waits for an answer gets [`Error::Closed`].
    pub fn close(&self) {
        self.loops.abort();
        self.inflight.lock().close();
    }

    /// Version range the broker supports for an API, if it knows the API at all.
    pub fn broker_versions(&self, api_key: i16) -> Option<(i16, i16)> {
        self.versions.get(&api_key).copied()
    }

    /// Queues a request and returns a handle for the response. `max_version` is the highest version
    /// the caller can handle.
    pub fn send<R: Request>(&self, req: &R, max_version: i16) -> Result<Reply<R::Response>> {
        let (lo, hi) = self
            .broker_versions(R::KEY)
            .ok_or_else(|| Error::protocol(format!("broker does not support API {}", R::KEY)))?;
        let version = hi.min(max_version).min(R::VERSIONS.max);
        if version < lo.max(R::VERSIONS.min) {
            return Err(Error::protocol(format!(
                "no common version for API {}: broker {lo}-{hi}, client up to {max_version}",
                R::KEY
            )));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let size = req.compute_size(version).map_err(Error::protocol)?;
        let mut frame = BytesMut::with_capacity(size + 64);
        frame.put_i32(0);
        RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(id)
            .with_client_id(Some(self.client_id.clone()))
            .encode(&mut frame, R::header_version(version))
            .map_err(Error::protocol)?;
        req.encode(&mut frame, version).map_err(Error::protocol)?;
        let len = (frame.len() - 4) as i32;
        frame[..4].copy_from_slice(&len.to_be_bytes());
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Outgoing {
                id,
                frame: frame.freeze(),
                reply,
            })
            .map_err(|_| Error::Closed)?;
        Ok(Reply {
            _loops: self.loops.clone(),
            rx,
            version,
            _response: PhantomData,
        })
    }
}

async fn write_loop(
    mut w: WriteHalf,
    mut rx: mpsc::UnboundedReceiver<Outgoing>,
    inflight: Arc<Mutex<Inflight>>,
) {
    while let Some(out) = rx.recv().await {
        {
            let mut inflight = inflight.lock();
            if inflight.closed {
                return;
            }
            inflight.queue.push_back((out.id, out.reply));
        }
        // With TLS, a part can still be in a buffer after the write.
        if w.write_all(&out.frame).await.is_err() || w.flush().await.is_err() {
            // The read loop sees the same failure and fails everything in flight.
            return;
        }
    }
}

async fn read_loop(mut r: ReadHalf, inflight: Arc<Mutex<Inflight>>) {
    if let Err(e) = read_frames(&mut r, &inflight).await {
        tracing::debug!("connection lost: {e}");
    }
    inflight.lock().close();
}

async fn read_frames(r: &mut ReadHalf, inflight: &Mutex<Inflight>) -> Result<()> {
    loop {
        let len = r.read_i32().await? as usize;
        if !(4..=MAX_FRAME).contains(&len) {
            return Err(Error::protocol(format!("bad frame length {len}")));
        }
        let mut frame = BytesMut::with_capacity(len);
        while frame.len() < len {
            let missing = len - frame.len();
            if r.read_buf(&mut (&mut frame).limit(missing)).await? == 0 {
                return Err(Error::Closed);
            }
        }
        let frame = frame.freeze();
        let id = (&frame[..4]).get_i32();
        let next = inflight.lock().queue.pop_front();
        match next {
            // A dropped receiver only means that nobody wants the answer anymore.
            Some((want, reply)) if want == id => drop(reply.send(frame)),
            _ => return Err(Error::protocol("response out of order")),
        }
    }
}
#[cfg(test)]
mod tests {
    use kafka_protocol::messages::{ApiVersionsResponse, api_versions_response::ApiVersion};
    use tokio::io::DuplexStream;

    use super::*;

    struct Split(Mutex<Option<DuplexStream>>);
    impl Network for Split {
        fn connect<'a>(
            &'a self,
            _: &'a str,
        ) -> futures::future::BoxFuture<'a, std::io::Result<(ReadHalf, WriteHalf)>> {
            let (r, w) = tokio::io::split(self.0.lock().take().unwrap());
            Box::pin(async move { Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf)) })
        }
    }

    async fn answer(peer: &mut DuplexStream) {
        let len = peer.read_i32().await.unwrap();
        let mut frame = vec![0; len as usize];
        peer.read_exact(&mut frame).await.unwrap();
        let id = (&frame[4..]).get_i32();
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .with_correlation_id(id)
            .encode(&mut out, ApiVersionsResponse::header_version(3))
            .unwrap();
        let versions = ApiVersion::default()
            .with_api_key(ApiVersionsRequest::KEY)
            .with_max_version(3);
        ApiVersionsResponse::default()
            .with_api_keys(vec![versions])
            .encode(&mut out, 3)
            .unwrap();
        peer.write_i32(out.len() as i32).await.unwrap();
        peer.write_all(&out).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_reply_closes_both_halves() {
        let (stream, mut peer) = tokio::io::duplex(4096);
        let net = Split(Mutex::new(Some(stream)));
        let security = Security::default();
        let connect = Conn::connect(&net, "test", "test", &security);
        let (conn, ()) = tokio::join!(biased; connect, answer(&mut peer));
        let conn = conn.unwrap();
        let reply = conn.send(&ApiVersionsRequest::default(), 3).unwrap();
        drop(conn);
        let finish = async {
            answer(&mut peer).await;
            reply.recv().await.unwrap();
            // A generic split, as for TLS, keeps the socket open until the reader goes away too.
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        };
        tokio::time::timeout(CONNECT_TIMEOUT, finish).await.unwrap();
    }
}
