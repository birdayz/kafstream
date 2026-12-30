//! Connections between hosts and brokers.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use bytes::BytesMut;
use futures::future::BoxFuture;
use kafka_client::network::{Network, ReadHalf, WriteHalf};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf as Read, WriteHalf as Write};
use tokio::sync::Notify;

use crate::{Cluster, Host, Sim};

const HOP: Duration = Duration::from_micros(500);
const BUFFER: usize = 1 << 20;

pub struct Wire {
    pub sim: Arc<Sim>,
    pub host: Arc<Host>,
    pub cluster: Arc<Cluster>,
}

impl Network for Wire {
    fn connect<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let broker = Cluster::parse(addr).ok_or(io::ErrorKind::AddrNotAvailable)?;
            self.host.pass_to(broker).await;
            tokio::time::sleep(self.sim.delay(HOP)).await;
            if !self.cluster.is_up(broker) {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let (near, near_wire) = tokio::io::duplex(BUFFER);
            let (far, far_wire) = tokio::io::duplex(BUFFER);
            let (near_out, near_in) = tokio::io::split(near_wire);
            let (far_out, far_in) = tokio::io::split(far_wire);
            // When the answers stop, the client connects again. What it has sent before can arrive after that.
            let lost = Arc::new(Lost::default());
            for (from, to, requests) in [(near_out, far_in, true), (far_out, near_in, false)] {
                let (sim, host) = (self.sim.clone(), self.host.clone());
                let (cluster, lost) = (self.cluster.clone(), lost.clone());
                tokio::spawn(async move {
                    tokio::select! {
                        biased;
                        () = host.killed() => {}
                        () = cluster.down(broker) => {}
                        _ = carry(from, to, &sim, &host, broker, &lost, requests) => {}
                    }
                });
            }
            tokio::spawn(self.cluster.clone().serve(broker, far));
            let (r, w) = tokio::io::split(near);
            Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf))
        })
    }

    fn random(&self) -> [u8; 24] {
        let mut out = [0; 24];
        self.sim.dice().fill(&mut out);
        out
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
async fn carry(
    mut from: Read<DuplexStream>,
    mut to: Write<DuplexStream>,
    sim: &Sim,
    host: &Host,
    broker: i32,
    lost: &Lost,
    requests: bool,
) -> io::Result<()> {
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
        tokio::time::sleep(sim.delay(HOP)).await;
        host.pass_to(broker).await;
        tokio::time::sleep(Duration::from_millis(lost.late.load(Relaxed))).await;
        if sim.fault(0.0005) {
            sim.log(format_args!("{}: connection to {broker} breaks", host.name));
            let (late, arrives) = {
                let mut dice = sim.dice();
                // Mostly short.
                ((dice.f64().powi(3) * 2000.0) as u64, dice.bool())
            };
            lost.late.store(late, Relaxed);
            if !requests || !arrives {
                break;
            }
            // The client thinks that this request is lost, and it is only slow.
            lost.answers.notify_one();
            tokio::time::sleep(Duration::from_millis(late)).await;
            sim.log(format_args!("{}: a lost request arrives", host.name));
        }
        to.write_all_buf(&mut buf).await?;
    }
    to.shutdown().await
}
