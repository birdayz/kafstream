//! Types that can be the key of a topic or store.

use anyhow::{Context, bail, ensure};
use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use crate::Result;

/// A type that can be the key of a [`Topic`](crate::Topic) and of the state.
///
/// Strings, bytes, integers and tuples are keys. `()` is for topics without keys. Your own structs become
/// keys with a derive:
///
/// ```
/// use kstreams::Key;
///
/// #[derive(Key)]
/// struct CustomerId(String);
///
/// #[derive(Key)]
/// struct CustomerDay {
///     customer: CustomerId,
///     day: u32,
/// }
/// ```
///
/// Strings and integers look the same in Kafka as those of the Java serializers, also in a struct with a
/// single field. Structs with more fields and tuples are encoded such that they sort by their first field,
/// then by the second one, and so on.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be a key",
    label = "not a key",
    note = "for your own struct, add `#[derive(kstreams::Key)]`",
    note = "for a topic without keys, use `()`"
)]
pub trait Key: Sized + Send + Sync + 'static {
    /// Appends the key as one of several parts, so that the end can be found and the order is kept.
    fn write_part(&self, out: &mut BytesMut);

    /// Reads what `write_part` wrote, and moves `input` behind it.
    fn read_part(input: &mut &[u8]) -> Result<Self>;

    /// Appends the key as it is in Kafka.
    fn write(&self, out: &mut BytesMut) {
        self.write_part(out);
    }

    fn read(mut bytes: &[u8]) -> Result<Self> {
        let key = Self::read_part(&mut bytes)?;
        ensure!(bytes.is_empty(), "the key is longer than expected");
        Ok(key)
    }

    /// For tools that show keys.
    fn schema() -> KeySchema;
}

/// What a key consists of, so that tools can show and parse it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KeySchema {
    Text,
    Bytes,
    U32,
    U64,
    I32,
    I64,
    Struct(Vec<KeySchema>),
}

impl Key for String {
    fn write_part(&self, out: &mut BytesMut) {
        write_escaped(self.as_bytes(), out);
    }

    fn read_part(input: &mut &[u8]) -> Result<Self> {
        Ok(String::from_utf8(read_escaped(input)?)?)
    }

    #[inline]
    fn write(&self, out: &mut BytesMut) {
        out.extend_from_slice(self.as_bytes());
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        Ok(str::from_utf8(bytes)?.to_string())
    }

    fn schema() -> KeySchema {
        KeySchema::Text
    }
}

macro_rules! bytes_key {
    ($($t:ty),*) => {$(
        impl Key for $t {
            fn write_part(&self, out: &mut BytesMut) {
                write_escaped(self, out);
            }

            fn read_part(input: &mut &[u8]) -> Result<Self> {
                Ok(read_escaped(input)?.into())
            }

            fn write(&self, out: &mut BytesMut) {
                out.extend_from_slice(self);
            }

            fn read(bytes: &[u8]) -> Result<Self> {
                Ok(bytes.to_vec().into())
            }

            fn schema() -> KeySchema {
                KeySchema::Bytes
            }
        }
    )*};
}
bytes_key!(Vec<u8>, Bytes);

macro_rules! int_key {
    // `$flip` moves negative numbers before the positive ones.
    ($($t:ident $schema:ident $flip:expr;)*) => {$(
        impl Key for $t {
            fn write_part(&self, out: &mut BytesMut) {
                out.put_slice(&(self ^ $flip).to_be_bytes());
            }

            fn read_part(input: &mut &[u8]) -> Result<Self> {
                let (head, tail) = input.split_first_chunk().context("the key is too short")?;
                *input = tail;
                Ok($t::from_be_bytes(*head) ^ $flip)
            }

            fn write(&self, out: &mut BytesMut) {
                out.put_slice(&self.to_be_bytes());
            }

            fn read(bytes: &[u8]) -> Result<Self> {
                let bytes = bytes.try_into().with_context(|| {
                    format!("a key of type {} has {} bytes", stringify!($t), bytes.len())
                })?;
                Ok($t::from_be_bytes(bytes))
            }

            fn schema() -> KeySchema {
                KeySchema::$schema
            }
        }
    )*};
}
int_key! {
    u32 U32 0;
    u64 U64 0;
    i32 I32 i32::MIN;
    i64 I64 i64::MIN;
}

impl Key for () {
    fn write_part(&self, _: &mut BytesMut) {}

    fn read_part(_: &mut &[u8]) -> Result<Self> {
        Ok(())
    }

    /// Whatever is there, nobody wants to know.
    fn read(_: &[u8]) -> Result<Self> {
        Ok(())
    }

    fn schema() -> KeySchema {
        KeySchema::Struct(Vec::new())
    }
}

macro_rules! tuple_key {
    ($($t:ident $i:tt),*) => {
        impl<$($t: Key),*> Key for ($($t,)*) {
            fn write_part(&self, out: &mut BytesMut) {
                $(self.$i.write_part(out);)*
            }

            fn read_part(input: &mut &[u8]) -> Result<Self> {
                Ok(($($t::read_part(input)?,)*))
            }

            fn schema() -> KeySchema {
                KeySchema::Struct(vec![$($t::schema()),*])
            }
        }
    };
}
tuple_key!(A 0, B 1);
tuple_key!(A 0, B 1, C 2);
tuple_key!(A 0, B 1, C 2, D 3);

/// Ends with `0 1`, and a zero becomes `0 255`. So a key sorts before all longer ones that start with it.
fn write_escaped(bytes: &[u8], out: &mut BytesMut) {
    for &b in bytes {
        out.put_u8(b);
        if b == 0 {
            out.put_u8(0xff);
        }
    }
    out.put_slice(&[0, 1]);
}

fn read_escaped(input: &mut &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        match **input {
            [0, 1, ref tail @ ..] => {
                *input = tail;
                return Ok(out);
            }
            [0, 0xff, ref tail @ ..] => {
                out.push(0);
                *input = tail;
            }
            [b, ref tail @ ..] if b != 0 => {
                out.push(b);
                *input = tail;
            }
            _ => bail!("malformed key"),
        }
    }
}

impl KeySchema {
    /// The key as text, with `/` between the parts.
    pub fn show(&self, key: &[u8]) -> Result<String> {
        Ok(match self {
            KeySchema::Text => String::read(key)?,
            KeySchema::Bytes => hex(key),
            KeySchema::U32 => u32::read(key)?.to_string(),
            KeySchema::U64 => u64::read(key)?.to_string(),
            KeySchema::I32 => i32::read(key)?.to_string(),
            KeySchema::I64 => i64::read(key)?.to_string(),
            KeySchema::Struct(_) => {
                let mut input = key;
                self.show_part(&mut input)?
            }
        })
    }

    fn show_part(&self, input: &mut &[u8]) -> Result<String> {
        Ok(match self {
            KeySchema::Text => String::read_part(input)?,
            KeySchema::Bytes => hex(&Vec::read_part(input)?),
            KeySchema::U32 => u32::read_part(input)?.to_string(),
            KeySchema::U64 => u64::read_part(input)?.to_string(),
            KeySchema::I32 => i32::read_part(input)?.to_string(),
            KeySchema::I64 => i64::read_part(input)?.to_string(),
            KeySchema::Struct(parts) => {
                let parts: Result<Vec<_>> = parts.iter().map(|p| p.show_part(input)).collect();
                parts?.join("/")
            }
        })
    }

    /// The opposite of `show`.
    pub fn parse(&self, text: &str) -> Result<BytesMut> {
        let mut out = BytesMut::new();
        match self {
            KeySchema::Text => out.extend_from_slice(text.as_bytes()),
            KeySchema::Bytes => out.extend_from_slice(&unhex(text)?),
            KeySchema::U32 => text.parse::<u32>()?.write(&mut out),
            KeySchema::U64 => text.parse::<u64>()?.write(&mut out),
            KeySchema::I32 => text.parse::<i32>()?.write(&mut out),
            KeySchema::I64 => text.parse::<i64>()?.write(&mut out),
            KeySchema::Struct(_) => {
                let mut parts = text.split('/');
                self.parse_part(&mut parts, &mut out)?;
                ensure!(parts.next().is_none(), "the key has fewer parts than that");
            }
        }
        Ok(out)
    }

    fn parse_part<'a>(
        &self,
        parts: &mut impl Iterator<Item = &'a str>,
        out: &mut BytesMut,
    ) -> Result<()> {
        if let KeySchema::Struct(schemas) = self {
            return schemas
                .iter()
                .try_for_each(|s| s.parse_part(&mut *parts, out));
        }
        let text = parts.next().context("the key has more parts than that")?;
        match self {
            KeySchema::Text => text.to_string().write_part(out),
            KeySchema::Bytes => unhex(text)?.write_part(out),
            KeySchema::U32 => text.parse::<u32>()?.write_part(out),
            KeySchema::U64 => text.parse::<u64>()?.write_part(out),
            KeySchema::I32 => text.parse::<i32>()?.write_part(out),
            KeySchema::I64 => text.parse::<i64>()?.write_part(out),
            KeySchema::Struct(_) => unreachable!("handled above"),
        }
        Ok(())
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Result<Vec<u8>> {
    let digits = text.as_bytes().chunks(2);
    let byte = |d: &[u8]| Ok(u8::from_str_radix(str::from_utf8(d)?, 16)?);
    digits.map(byte).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Key;

    #[derive(Key, Debug, Clone, PartialEq, PartialOrd)]
    struct Customer(String);

    #[derive(Key, Debug, Clone, PartialEq, PartialOrd)]
    struct Day {
        customer: Customer,
        change: i64,
        extra: (u32, Vec<u8>),
    }

    fn bytes<K: Key>(k: &K) -> Vec<u8> {
        let mut out = BytesMut::new();
        k.write(&mut out);
        out.to_vec()
    }

    #[test]
    fn single_keys_are_like_those_of_the_java_client() {
        assert_eq!(bytes(&"alice".to_string()), b"alice");
        assert_eq!(bytes(&Customer("alice".into())), b"alice");
        assert_eq!(bytes(&7i32), [0, 0, 0, 7]);
        assert_eq!(bytes(&-1i64), [0xff; 8]);
        assert_eq!(i64::read(&[0xff; 8]).unwrap(), -1);
        assert!(u32::read(b"alice").is_err());
        assert!(String::read(&[0xff]).is_err());
    }

    #[test]
    fn composite_keys_keep_their_order() {
        let mut keys = Vec::new();
        for customer in ["", "a", "a\0", "a\0b", "ab", "b"] {
            for change in [i64::MIN, -5, 0, 5, i64::MAX] {
                for extra in [(0, vec![]), (0, vec![0]), (1, vec![0xff])] {
                    let customer = Customer(customer.into());
                    keys.push(Day {
                        customer,
                        change,
                        extra,
                    });
                }
            }
        }
        for a in &keys {
            assert_eq!(&Day::read(&bytes(a)).unwrap(), a);
            for b in &keys {
                assert_eq!(bytes(a).cmp(&bytes(b)), a.partial_cmp(b).unwrap());
            }
        }
        assert!(Day::read(&bytes(&keys[0])[1..]).is_err());
    }

    #[test]
    fn tools_can_show_and_parse_keys() {
        let key = Day {
            customer: Customer("alice".into()),
            change: -5,
            extra: (3, vec![0, 0xab]),
        };
        let schema = Day::schema();
        assert_eq!(schema.show(&bytes(&key)).unwrap(), "alice/-5/3/00ab");
        assert_eq!(schema.parse("alice/-5/3/00ab").unwrap(), bytes(&key));
        assert!(schema.parse("alice/-5").is_err());
        assert_eq!(i64::schema().parse("-5").unwrap(), bytes(&-5i64));
        assert_eq!(Customer::schema().show(b"a/b").unwrap(), "a/b");
    }
}
