//! Where connections to brokers come from.

use std::io;

use futures::future::BoxFuture;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

pub type ReadHalf = Box<dyn AsyncRead + Send + Unpin>;
pub type WriteHalf = Box<dyn AsyncWrite + Send + Unpin>;

/// Everything that comes from outside of the client, except for the time, which is that of tokio. So a simulation can replace
/// it, and a run with the same seed does the same (K-18).
pub trait Network: Send + Sync + 'static {
    /// `addr` is `host:port`.
    fn connect<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>>;

    /// Nobody may be able to guess it, except in a simulation. It is used for logins.
    #[expect(clippy::disallowed_methods, reason = "this is where it comes from")]
    fn random(&self) -> [u8; 24] {
        rand::random()
    }
}

/// The network of the operating system.
pub struct Tcp;

impl Network for Tcp {
    fn connect<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let stream = TcpStream::connect(addr).await?;
            stream.set_nodelay(true)?;
            let (r, w) = stream.into_split();
            Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf))
        })
    }
}
