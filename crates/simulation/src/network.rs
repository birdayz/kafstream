//! Connections between hosts and brokers.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use futures::future::BoxFuture;
use kafka_client::network::{Network, ReadHalf, WriteHalf};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf as Read, WriteHalf as Write};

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
            for (from, to) in [(near_out, far_in), (far_out, near_in)] {
                let (sim, host) = (self.sim.clone(), self.host.clone());
                let cluster = self.cluster.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        biased;
                        () = host.killed() => {}
                        () = cluster.down(broker) => {}
                        _ = carry(from, to, &sim, &host, broker) => {}
                    }
                });
            }
            tokio::spawn(self.cluster.clone().serve(broker, far));
            let (r, w) = tokio::io::split(near);
            Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf))
        })
    }
}

/// Moves bytes in one direction, in order.
async fn carry(
    mut from: Read<DuplexStream>,
    mut to: Write<DuplexStream>,
    sim: &Sim,
    host: &Host,
    broker: i32,
) -> io::Result<()> {
    let mut buf = BytesMut::with_capacity(BUFFER);
    while from.read_buf(&mut buf).await? > 0 {
        tokio::time::sleep(sim.delay(HOP)).await;
        host.pass_to(broker).await;
        if sim.fault(0.0005) {
            sim.log(format_args!("{}: connection to {broker} breaks", host.name));
            break;
        }
        to.write_all_buf(&mut buf).await?;
    }
    to.shutdown().await
}
