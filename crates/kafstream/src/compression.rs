//! Compression of state, in files and in the log (S-26 and C-20 in `docs/spec`).

use std::io::{Read, Write};
use std::str::FromStr;

use anyhow::{Context, bail};
use bytes::{Buf, Bytes};
use slatedb::config::CompressionCodec;

use crate::Result;

/// How something is compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Codec {
    None,
    /// Needs a bit less CPU time than the other one, and more space.
    Lz4,
    /// The default.
    Zstd,
}

/// How state is compressed, see [`Config::compression`](crate::Config::compression).
///
/// ```
/// use kafstream::{Codec, Compression, Config};
///
/// let config = Config {
///     compression: Compression { wal: Codec::Lz4, state: Codec::None },
///     ..Config::new("localhost:9092", "s3://bucket/state")
/// };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Compression {
    /// The files of the databases. They stay, and are read again.
    pub state: Codec,
    /// The write-ahead log. It is written with each checkpoint, and deleted after an hour.
    pub wal: Codec,
}

impl Compression {
    pub const NONE: Self = Compression {
        state: Codec::None,
        wal: Codec::None,
    };
}

impl Default for Compression {
    fn default() -> Self {
        Compression {
            state: Codec::Zstd,
            wal: Codec::Zstd,
        }
    }
}

impl FromStr for Codec {
    type Err = crate::Error;

    fn from_str(name: &str) -> Result<Self> {
        Ok(match name {
            "none" => Codec::None,
            "lz4" => Codec::Lz4,
            "zstd" => Codec::Zstd,
            _ => bail!("{name:?} is not `none`, `lz4` or `zstd`"),
        })
    }
}

/// Anything smaller stays as it is.
const WORTH_IT: usize = 256;
/// The fastest one. More make it hardly smaller, but cost much more time.
const ZSTD_LEVEL: i32 = 1;

/// First byte of what was packed.
const PLAIN: u8 = 0;
const LZ4: u8 = 1;
const ZSTD: u8 = 2;

impl Codec {
    /// For SlateDB, which compresses each block of a file on its own.
    pub(crate) fn of_files(self) -> Option<CompressionCodec> {
        match self {
            Codec::None => None,
            Codec::Lz4 => Some(CompressionCodec::Lz4),
            Codec::Zstd => Some(CompressionCodec::Zstd),
        }
    }

    /// The pieces together, with a first byte that says how to [`unpack`] them. They are not compressed if that would not
    /// make them smaller.
    pub(crate) fn pack(self, pieces: Vec<Bytes>) -> Result<Vec<Bytes>> {
        let size = pieces.iter().map(Bytes::len).sum::<usize>();
        let packed = match self {
            _ if size < WORTH_IT => None,
            Codec::None => None,
            Codec::Lz4 => {
                let mut to = lz4_flex::frame::FrameEncoder::new(vec![LZ4]);
                pieces.iter().try_for_each(|p| to.write_all(p))?;
                Some(to.finish()?)
            }
            Codec::Zstd => {
                let mut to = zstd::Encoder::new(vec![ZSTD], ZSTD_LEVEL)?;
                // Otherwise it takes memory for a large one.
                to.set_pledged_src_size(Some(size as u64))?;
                pieces.iter().try_for_each(|p| to.write_all(p))?;
                Some(to.finish()?)
            }
        };
        Ok(match packed {
            Some(packed) if packed.len() <= size => vec![packed.into()],
            _ => {
                let plain = Bytes::from_static(&[PLAIN]);
                [plain].into_iter().chain(pieces).collect()
            }
        })
    }
}

pub(crate) fn unpack(mut data: Bytes) -> Result<Bytes> {
    let mut out = Vec::new();
    match data.try_get_u8().context("there is nothing")? {
        PLAIN => return Ok(data),
        LZ4 => lz4_flex::frame::FrameDecoder::new(&data[..]).read_to_end(&mut out)?,
        ZSTD => zstd::Decoder::new(&data[..])?.read_to_end(&mut out)?,
        other => bail!("unknown compression {other}"),
    };
    Ok(out.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_packed_comes_back() {
        let mut random = fastrand::Rng::with_seed(1);
        for len in [0, 1, 200, 255, 256, 5000, 3 << 20] {
            let same = Bytes::from(vec![7; len]);
            let noise: Bytes = (0..len).map(|_| random.u8(..)).collect();
            for (data, shrinks) in [(same, len >= WORTH_IT), (noise, false)] {
                let at = data.len() / 3;
                let pieces = vec![data.slice(..at), Bytes::new(), data.slice(at..)];
                for codec in [Codec::None, Codec::Lz4, Codec::Zstd] {
                    let packed = codec.pack(pieces.clone()).unwrap().concat();
                    // Never more than the first byte.
                    assert!(packed.len() <= len + 1);
                    let is_small = packed.len() < len / 4 + 30 && len >= WORTH_IT;
                    assert_eq!(is_small, shrinks && codec != Codec::None, "{codec:?} {len}");
                    assert_eq!(unpack(packed.into()).unwrap(), data);
                }
            }
        }
        assert!(unpack(Bytes::from_static(b"\x09abc")).is_err());
        assert!(unpack(Bytes::from_static(b"\x02abc")).is_err());
        assert!(unpack(Bytes::new()).is_err());
    }
}
