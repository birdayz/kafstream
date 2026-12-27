//! How a record says which schema it has.

/// For keys. We never write it, but have to remove it when a record gets another key.
pub const KEY_HEADER: &str = "__key_schema_id";
pub const VALUE_HEADER: &str = "__value_schema_id";

/// A numeric ID of 4 bytes follows, which is only unique in its context.
const ID: u8 = 0;
/// A GUID of 16 bytes follows.
const GUID: u8 = 1;
/// A message of a protobuf file is not nested deeper than that.
const MAX_DEPTH: i64 = 64;

pub type Guid = [u8; 16];

/// The schema of a record, as the record names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Id {
    Guid(Guid),
    /// Only in one context.
    Number(i32),
}

impl std::fmt::Display for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Id::Guid(guid) => f.write_str(&show_guid(guid)),
            Id::Number(id) => write!(f, "{id}"),
        }
    }
}

/// Like `83b70c12-34fb-1e39-d0be-42ff2ba76a80`.
fn show_guid(guid: &Guid) -> String {
    let mut out = String::new();
    for (i, byte) in guid.iter().enumerate() {
        let dash = if [4, 6, 8, 10].contains(&i) { "-" } else { "" };
        out += &format!("{dash}{byte:02x}");
    }
    out
}

/// The ID of the schema and the value without it, for formats that have nothing between the two, such as Avro. The header
/// counts more, as in the clients of Confluent.
pub fn find<'a>(header: Option<&[u8]>, value: &'a [u8]) -> Option<(Id, &'a [u8])> {
    let read = |bytes: &[u8]| match bytes {
        [GUID, guid @ ..] => Some(Id::Guid(*guid.first_chunk()?)),
        [ID, id @ ..] => {
            let id = i32::from_be_bytes(*id.first_chunk()?);
            (id > 0).then_some(Id::Number(id))
        }
        _ => None,
    };
    match header {
        Some(header) => Some((read(header)?, value)),
        None => Some((read(value)?, behind_id(value)?)),
    }
}

/// Reads `83b70c12-34fb-1e39-d0be-42ff2ba76a80`.
pub fn parse_guid(text: &str) -> Option<Guid> {
    let digits: Vec<u8> = text.bytes().filter(|b| *b != b'-').collect();
    if digits.len() != 32 {
        return None;
    }
    let mut guid = [0; 16];
    for (byte, pair) in guid.iter_mut().zip(digits.chunks(2)) {
        *byte = u8::from_str_radix(str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(guid)
}

/// The value of the header. `message` is the way to a protobuf message in its file, and empty for other formats.
pub fn header(guid: Guid, message: &[i32]) -> Vec<u8> {
    let mut out = vec![GUID];
    out.extend(guid);
    put_message(message, &mut out);
    out
}

/// What comes before the value.
pub fn prefix(id: i32, message: &[i32]) -> Vec<u8> {
    let mut out = vec![ID];
    out.extend(id.to_be_bytes());
    put_message(message, &mut out);
    out
}

fn put_message(message: &[i32], out: &mut Vec<u8>) {
    match message {
        [] => {}
        // The first one of a file is so common that it has a short form.
        [0] => out.push(0),
        path => {
            put_varint(path.len() as i64, out);
            path.iter().for_each(|i| put_varint(i64::from(*i), out));
        }
    }
}

fn put_varint(n: i64, out: &mut Vec<u8>) {
    let mut n = ((n << 1) ^ (n >> 63)) as u64;
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn varint(data: &mut &[u8]) -> Option<i64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let (byte, rest) = data.split_first()?;
        *data = rest;
        n |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((n >> 1) as i64 ^ -((n & 1) as i64));
        }
    }
    None
}

/// What comes behind an ID at the start, if there is one.
fn behind_id(value: &[u8]) -> Option<&[u8]> {
    match value {
        [ID, a, b, c, d, rest @ ..] if i32::from_be_bytes([*a, *b, *c, *d]) > 0 => Some(rest),
        [GUID, rest @ ..] => rest.get(16..),
        _ => None,
    }
}

/// A protobuf message without the ID of a schema before it. No message begins with 0 or 1, because there is no field with
/// the number 0. So there is no doubt whether there is one.
pub fn bare_protobuf(value: &[u8]) -> &[u8] {
    let message = || {
        let mut rest = behind_id(value)?;
        let depth = varint(&mut rest).filter(|n| (0..=MAX_DEPTH).contains(n))?;
        for _ in 0..depth {
            varint(&mut rest).filter(|i| *i >= 0)?;
        }
        Some(rest)
    };
    match value.first() {
        Some(0 | 1) => message().unwrap_or(value),
        _ => value,
    }
}

/// The same for JSON, which is text.
pub fn bare_json(value: &[u8]) -> &[u8] {
    match value.first() {
        Some(0 | 1) => behind_id(value).unwrap_or(value),
        _ => value,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_bytes_as_the_client_of_confluent() {
        let guid = parse_guid("22ddf5cd-2488-c02c-2bee-4fea48724e9f").unwrap();
        // Written by confluent-kafka 2.x for Python.
        assert_eq!(
            header(guid, &[]),
            b"\x01\"\xdd\xf5\xcd$\x88\xc0,+\xeeO\xeaHrN\x9f"
        );
        assert_eq!(prefix(2, &[]), b"\x00\x00\x00\x00\x02");
        assert_eq!(prefix(2, &[0]), b"\x00\x00\x00\x00\x02\x00");
        assert_eq!(prefix(2, &[1]), b"\x00\x00\x00\x00\x02\x02\x02");
        assert_eq!(prefix(2, &[2, 0]), b"\x00\x00\x00\x00\x02\x04\x04\x00");
        assert_eq!(prefix(2, &[100]), b"\x00\x00\x00\x00\x02\x02\xc8\x01");
        assert_eq!(parse_guid("22ddf5cd"), None);
        assert_eq!(parse_guid("zzddf5cd-2488-c02c-2bee-4fea48724e9f"), None);
    }

    #[test]
    fn ids_before_a_value_are_found() {
        let message = [8, 5];
        for path in [&[0][..], &[3], &[1, 0], &[0, 0, 200]] {
            for id in [prefix(7, path), header([9; 16], path)] {
                assert_eq!(bare_protobuf(&[&id[..], &message].concat()), message);
                // An empty message has no bytes.
                assert_eq!(bare_protobuf(&id), b"");
            }
        }
        for id in [prefix(7, &[]), header([9; 16], &[])] {
            assert_eq!(bare_json(&[&id[..], b"{}"].concat()), b"{}");
        }
    }

    #[test]
    fn the_schema_of_a_record_is_found() {
        let guid = parse_guid("22ddf5cd-2488-c02c-2bee-4fea48724e9f").unwrap();
        assert_eq!(
            Id::Guid(guid).to_string(),
            "22ddf5cd-2488-c02c-2bee-4fea48724e9f"
        );
        let (by_guid, by_number) = (header(guid, &[]), prefix(7, &[]));
        // In the header, the value stays as it is, also if it looks like something else.
        for value in [&b"abc"[..], b"", &by_number] {
            assert_eq!(find(Some(&by_guid), value), Some((Id::Guid(guid), value)));
            assert_eq!(find(Some(&by_number), value), Some((Id::Number(7), value)));
        }
        assert_eq!(
            find(None, b"\0\0\0\0\x07abc"),
            Some((Id::Number(7), &b"abc"[..]))
        );
        assert_eq!(
            find(None, &[&by_guid[..], b"abc"].concat()),
            Some((Id::Guid(guid), &b"abc"[..]))
        );
        for (header, value) in [
            (None, &b"abc"[..]),
            (None, b""),
            (None, &[0, 0, 0]),
            (None, &[0; 9]),
            (Some(&b"x"[..]), &by_number),
            (Some(b""), b""),
        ] {
            assert_eq!(find(header, value), None);
        }
    }

    #[test]
    fn anything_else_stays_as_it_is() {
        let all: [&[u8]; 9] = [
            b"",
            &[8, 5],
            &[0],
            &[1],
            // Too short, no ID, no message, far too deep, and a negative one.
            &[0, 0, 0, 0, 7],
            &[0, 0, 0, 0, 0, 0, 8, 5],
            &[1, 2, 3],
            &[0, 0, 0, 0, 7, 0xff, 0xff, 0xff, 0xff, 0x0f],
            &[0, 0, 0, 0, 7, 2, 1],
        ];
        for value in all {
            assert_eq!(bare_protobuf(value), value);
        }
        for value in [
            &b""[..],
            b"{}",
            b" [1]",
            &[0, 1],
            &[1, 2, 3],
            &[0, 0xff, 0, 0, 0, b'{'],
        ] {
            assert_eq!(bare_json(value), value);
        }
    }
}
