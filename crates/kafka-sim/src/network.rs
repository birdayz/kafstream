//! Connections between hosts and brokers.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::BytesMut;
use futures::future::BoxFuture;
use kafka_client::network::{Network, ReadHalf, Socket, TlsWorld, WriteHalf};
use tokio::io::{
    AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, duplex,
};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use crate::{Cluster, Host, Sim};

pub(crate) const HOP: Duration = Duration::from_micros(500);
const BUFFER: usize = 1 << 20;

pub struct Wire {
    pub sim: Arc<Sim>,
    pub host: Arc<Host>,
    pub cluster: Arc<Cluster>,
}

impl Network for Wire {
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let broker = Cluster::parse(addr).ok_or(io::ErrorKind::AddrNotAvailable)?;
            self.host.pass_to(broker).await;
            tokio::time::sleep(self.sim.delay(HOP)).await;
            if !self.cluster.is_up(broker) {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            // A pipe for each way and each side, so that whoever drops one end closes only that one, as with TCP.
            let ((near_w, near_out), (near_in, near_r)) = (duplex(BUFFER), duplex(BUFFER));
            let ((far_w, far_out), (far_in, far_r)) = (duplex(BUFFER), duplex(BUFFER));
            let (alive, gone) = watch::channel(());
            let alive = Arc::new(alive);
            // When the answers stop, the client connects again. What it has sent before can arrive after that.
            let lost = Arc::new(Lost::default());
            for (from, to, requests) in [(near_out, far_in, true), (far_out, near_in, false)] {
                let (sim, host) = (self.sim.clone(), self.host.clone());
                let (cluster, lost) = (self.cluster.clone(), lost.clone());
                let mut gone = gone.clone();
                let patience = socket.patience.filter(|_| requests);
                // Nothing gets out of a host without power, also not that a connection has ended. When its client does not
                // exist any more either, nothing can happen here.
                let over = async move {
                    let _ = gone.changed().await;
                };
                tokio::spawn(async move {
                    tokio::select! {
                        biased;
                        () = host.killed() => {}
                        () = async { tokio::join!(host.without_power(), over); } => {}
                        () = cluster.down(broker) => {}
                        _ = carry(from, to, &sim, &host, broker, &lost, requests, patience) => {}
                    }
                });
            }
            let far = tokio::io::join(far_r, far_w);
            tokio::spawn(self.cluster.clone().serve(broker, far));
            let (r, w) = (End(near_r, alive.clone()), End(near_w, alive));
            Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf))
        })
    }

    fn random(&self) -> [u8; 24] {
        let mut out = [0; 24];
        self.sim.dice().fill(&mut out);
        out
    }

    fn now_ms(&self) -> i64 {
        self.sim.now_ms()
    }

    fn tls(&self) -> Option<TlsWorld> {
        Some(self.sim.tls().clone())
    }
}

/// One way of a connection at its client, which exists as long as one of them does.
struct End(
    DuplexStream,
    #[expect(dead_code, reason = "its end counts")] Arc<watch::Sender<()>>,
);

impl AsyncRead for End {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for End {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// A connection that is lost for the client. What it has sent can still arrive.
#[derive(Default)]
struct Lost {
    late: AtomicU64,
    /// There are no more of them.
    answers: Notify,
}

/// Moves bytes in one direction, in order.
#[expect(clippy::too_many_arguments)]
async fn carry(
    mut from: DuplexStream,
    mut to: DuplexStream,
    sim: &Sim,
    host: &Host,
    broker: i32,
    lost: &Lost,
    requests: bool,
    patience: Option<Duration>,
) -> io::Result<()> {
    // The system of the client gives up, so nothing of it arrives any more.
    let gives_up = async |since: Instant| match patience {
        Some(patience) => tokio::time::sleep_until(since + patience).await,
        None => std::future::pending().await,
    };
    let mut buf = BytesMut::with_capacity(BUFFER);
    loop {
        let read = tokio::select! {
            biased;
            () = lost.answers.notified(), if !requests => break,
            read = from.read_buf(&mut buf) => read?,
        };
        if read == 0 {
            break;
        }
        sim.note(&buf);
        let since = Instant::now();
        tokio::time::sleep(sim.delay(HOP)).await;
        tokio::select! {
            biased;
            () = host.pass_to(broker) => {}
            () = gives_up(since) => {
                sim.log(format_args!("{}: gives up its connection to {broker}", host.name));
                lost.answers.notify_one();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(lost.late.load(Relaxed))).await;
        if sim.fault(0.0005) {
            sim.log(format_args!("{}: connection to {broker} breaks", host.name));
            let (late, arrives) = {
                let mut dice = sim.dice();
                // Mostly short.
                ((dice.f64().powi(3) * 2000.0) as u64, dice.bool())
            };
            let late = patience.map_or(late, |p| late.min(p.as_millis() as u64));
            lost.late.store(late, Relaxed);
            if !requests || !arrives {
                break;
            }
            // The client thinks that this request is lost, and it is only slow.
            lost.answers.notify_one();
            tokio::time::sleep(Duration::from_millis(late)).await;
            sim.log(format_args!("{}: a lost request arrives", host.name));
        }
        tokio::select! {
            biased;
            written = to.write_all_buf(&mut buf) => written?,
            () = gives_up(Instant::now()) => {
                lost.answers.notify_one();
                break;
            }
        }
    }
    to.shutdown().await
}
