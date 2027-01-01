//! Where connections to brokers come from.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use rustls::crypto::CryptoProvider;
use rustls::time_provider::TimeProvider;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpSocket;

pub type ReadHalf = Box<dyn AsyncRead + Send + Unpin>;
pub type WriteHalf = Box<dyn AsyncWrite + Send + Unpin>;

/// How a connection should be.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Socket {
    /// Buffers of the operating system. `None` leaves it to choose, and to change them as needed.
    pub send_buffer: Option<u32>,
    pub receive_buffer: Option<u32>,
    /// On Linux, how long TCP tolerates unacknowledged data or a closed receive window.
    /// This does not set a deadline on delivery to the broker.
    pub patience: Option<Duration>,
}

/// Everything that comes from outside of the client, except for the time, which is that of tokio. So a simulation can replace
/// it, and a run with the same seed does the same (K-18).
pub trait Network: Send + Sync + 'static {
    /// `addr` is `host:port`, normally with one of the addresses of [`resolve`](Self::resolve).
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>>;

    /// All addresses of a host, for one after the other when a connection fails.
    fn resolve<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        Box::pin(async move { Ok(vec![host.to_string()]) })
    }

    /// Nobody may be able to guess it, except in a simulation. It is used for logins.
    fn random(&self) -> [u8; 24];

    /// The clock on the wall, in milliseconds since 1970. It can jump.
    fn now_ms(&self) -> i64;

    /// TLS has random numbers and a clock of its own. This replaces them in a simulation.
    fn tls(&self) -> Option<TlsWorld> {
        None
    }
}

/// Where TLS gets its random numbers, keys and time from.
#[derive(Clone)]
pub struct TlsWorld {
    pub provider: Arc<CryptoProvider>,
    pub time: Arc<dyn TimeProvider>,
}

/// The network of the operating system.
pub struct Tcp;

impl Network for Tcp {
    #[expect(clippy::disallowed_methods, reason = "this is where it comes from")]
    fn random(&self) -> [u8; 24] {
        rand::random()
    }

    #[expect(clippy::disallowed_methods, reason = "this is where it comes from")]
    fn now_ms(&self) -> i64 {
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        since.map_or(0, |t| t.as_millis() as i64)
    }

    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let addr = match addr.parse() {
                Ok(addr) => addr,
                Err(_) => {
                    let all: Vec<SocketAddr> = tokio::net::lookup_host(addr).await?.collect();
                    let first = preferred(all.iter().map(SocketAddr::ip)).first().copied();
                    let first = first.and_then(|ip| all.iter().find(|a| a.ip() == ip));
                    *first.ok_or(io::ErrorKind::NotFound)?
                }
            };
            let new = match addr {
                SocketAddr::V4(_) => TcpSocket::new_v4()?,
                SocketAddr::V6(_) => TcpSocket::new_v6()?,
            };
            if let Some(size) = socket.send_buffer {
                new.set_send_buffer_size(size)?;
            }
            if let Some(size) = socket.receive_buffer {
                new.set_recv_buffer_size(size)?;
            }
            new.set_keepalive(true)?;
            new.set_nodelay(true)?;
            // Other systems keep on trying for some minutes.
            #[cfg(target_os = "linux")]
            if socket.patience.is_some() {
                socket2::SockRef::from(&new).set_tcp_user_timeout(socket.patience)?;
            }
            let (r, w) = new.connect(addr).await?.into_split();
            Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf))
        })
    }

    fn resolve<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        Box::pin(async move {
            if host.parse::<IpAddr>().is_ok() {
                return Ok(vec![host.to_string()]);
            }
            let all = tokio::net::lookup_host((host, 0)).await?;
            let all = preferred(all.map(|a| a.ip()));
            if all.is_empty() {
                return Err(io::ErrorKind::NotFound.into());
            }
            Ok(all.iter().map(IpAddr::to_string).collect())
        })
    }
}

/// Only IPv4 or only IPv6, whatever the first one is: that is what the system prefers.
fn of_one_kind(all: impl Iterator<Item = IpAddr>) -> Vec<IpAddr> {
    let mut out: Vec<IpAddr> = Vec::new();
    for ip in all {
        // The system can name an address once for each kind of socket.
        let fits = out
            .first()
            .is_none_or(|first| first.is_ipv4() == ip.is_ipv4());
        if fits && !out.contains(&ip) {
            out.push(ip);
        }
    }
    out
}

/// What we try for a name, from what the system says.
fn preferred(all: impl Iterator<Item = IpAddr>) -> Vec<IpAddr> {
    let mut all: Vec<IpAddr> = all.collect();
    // Stable, so the order of the system stays within each kind.
    all.sort_by_key(IpAddr::is_ipv6);
    of_one_kind(all.into_iter())
}

/// `host:port`, with brackets around an IPv6 address.
pub(crate) fn address(host: &str, port: u16) -> String {
    match host.contains(':') {
        true => format!("[{host}]:{port}"),
        false => format!("{host}:{port}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: ClientUtilsTest.testFilterPreferredAddresses
    #[test]
    fn the_first_address_says_which_kind_is_used() {
        let ips =
            |all: &[&str]| -> Vec<IpAddr> { all.iter().map(|a| a.parse().unwrap()).collect() };
        let v4 = ips(&["10.200.20.100", "10.200.20.101"]);
        let v6 = ips(&["fd00::1"]);
        let both = [v4.clone(), v6.clone()].concat();
        assert_eq!(of_one_kind(both.into_iter()), v4);
        let both = [v6.clone(), v4].concat();
        assert_eq!(of_one_kind(both.into_iter()), v6);
    }

    /// Java lists IPv4 before IPv6 (`java.net.preferIPv6Addresses` is false), whatever the system says. With
    /// `localhost` as `::1` first, it still connects to a broker that only listens on `127.0.0.1`.
    #[test]
    fn a_name_with_both_kinds_is_ipv4() {
        let ips =
            |all: &[&str]| -> Vec<IpAddr> { all.iter().map(|a| a.parse().unwrap()).collect() };
        let system = ips(&["::1", "127.0.0.1", "10.0.0.1"]);
        assert_eq!(
            preferred(system.into_iter()),
            ips(&["127.0.0.1", "10.0.0.1"])
        );
        let only = ips(&["fd00::1", "fd00::2"]);
        assert_eq!(preferred(only.clone().into_iter()), only);
    }

    #[test]
    fn addresses_of_ipv6_have_brackets() {
        assert_eq!(address("::1", 9092), "[::1]:9092");
        assert_eq!(address("kafka", 9092), "kafka:9092");
    }
}
