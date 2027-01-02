//! The body of a `Produce` request, in pieces, so that batches are not copied into it.

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use uuid::Uuid;

/// Writes the body from its beginning to its end, for `Conn::start_parts`.
pub(crate) struct ProduceBody {
    version: i16,
    out: BytesMut,
    pieces: Vec<Bytes>,
}

impl ProduceBody {
    /// `topics` is how many of them follow.
    pub(crate) fn new(
        version: i16,
        txn_id: Option<&str>,
        acks: i16,
        timeout: Duration,
        topics: usize,
    ) -> Self {
        let mut body = ProduceBody {
            version,
            out: BytesMut::with_capacity(256),
            pieces: Vec::new(),
        };
        match txn_id {
            Some(id) => body.text(id),
            None if body.is_compact() => body.out.put_u8(0),
            None => body.out.put_i16(-1),
        }
        body.out.put_i16(acks);
        body.out.put_i32(timeout.as_millis() as i32);
        body.len(topics);
        body
    }

    /// Lengths are varints, and there can be more fields at the end of everything.
    fn is_compact(&self) -> bool {
        self.version >= 9
    }

    fn len(&mut self, n: usize) {
        if !self.is_compact() {
            self.out.put_i32(n as i32);
            return;
        }
        let mut n = n + 1;
        while n >= 0x80 {
            self.out.put_u8(n as u8 | 0x80);
            n >>= 7;
        }
        self.out.put_u8(n as u8);
    }

    fn text(&mut self, text: &str) {
        match self.is_compact() {
            true => self.len(text.len()),
            false => self.out.put_i16(text.len() as i16),
        }
        self.out.extend_from_slice(text.as_bytes());
    }

    fn no_more_fields(&mut self) {
        if self.is_compact() {
            self.out.put_u8(0);
        }
    }

    /// From version 13 on, topics have an ID instead of a name. So many `batches` follow, and then `end_topic`.
    pub(crate) fn topic(&mut self, name: &str, id: Uuid, batches: usize) {
        match self.version {
            13.. => self.out.extend_from_slice(id.as_bytes()),
            _ => self.text(name),
        }
        self.len(batches);
    }

    pub(crate) fn batch(&mut self, partition: i32, data: Bytes) {
        self.out.put_i32(partition);
        self.len(data.len());
        self.pieces.push(self.out.split().freeze());
        self.pieces.push(data);
        self.no_more_fields();
    }

    pub(crate) fn end_topic(&mut self) {
        self.no_more_fields();
    }

    pub(crate) fn finish(mut self) -> Vec<Bytes> {
        self.no_more_fields();
        self.pieces.push(self.out.freeze());
        self.pieces
    }
}

#[cfg(test)]
mod tests {
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use kafka_protocol::messages::{ProduceRequest, TransactionalId};
    use kafka_protocol::protocol::{Encodable, Message};

    use super::*;
    use crate::client::{str_bytes, topic_name};

    /// Java: ProduceRequestTest.testBuildWithCurrentMessageFormat
    /// Java: ProduceRequestTest.testBuildWithCurrentMessageFormatWithoutTopicId
    /// Java: ProduceRequestTest.testBuilderOldestAndLatestAllowed
    #[test]
    fn java_produce_builders() {
        use base64::Engine;
        use base64::engine::general_purpose::STANDARD;

        use crate::compression::KafkaCompression;
        use crate::records::{BatchBuilder, Stamp};

        // Kafka 4.4.0 ProduceRequest.Builder.build(version).serialize(), without headers.
        // Each row has three distinct bodies: v3–8, v9–12 and v13. Fix the SimpleRecord
        // timestamp at 10 ms as in the two current-format cases.
        let expected = [
            [
                "//8AAQAAE4gAAAABAAAAAAABAAAACQAAAEUAAAAAAAAAAAAAADn/////AtXtfnsAAAAAAAAAAAAAAAAACgAAAAAAAAAK//////////////////8AAAABDgAAAAECYQA=",
                "AAABAAATiAIBAgAAAAlGAAAAAAAAAAAAAAA5/////wLV7X57AAAAAAAAAAAAAAAAAAoAAAAAAAAACv//////////////////AAAAAQ4AAAABAmEAAAAA",
                "AAABAAATiAIfcSabe9bsAoo7g1NE9oJaAgAAAAlGAAAAAAAAAAAAAAA5/////wLV7X57AAAAAAAAAAAAAAAAAAoAAAAAAAAACv//////////////////AAAAAQ4AAAABAmEAAAAA",
            ],
            [
                "//8AAQAAE4gAAAABAAV0b3BpYwAAAAEAAAAJAAAARQAAAAAAAAAAAAAAOf////8C1e1+ewAAAAAAAAAAAAAAAAAKAAAAAAAAAAr//////////////////wAAAAEOAAAAAQJhAA==",
                "AAABAAATiAIGdG9waWMCAAAACUYAAAAAAAAAAAAAADn/////AtXtfnsAAAAAAAAAAAAAAAAACgAAAAAAAAAK//////////////////8AAAABDgAAAAECYQAAAAA=",
                "AAABAAATiAIAAAAAAAAAAAAAAAAAAAAAAgAAAAlGAAAAAAAAAAAAAAA5/////wLV7X57AAAAAAAAAAAAAAAAAAoAAAAAAAAACv//////////////////AAAAAQ4AAAABAmEAAAAA",
            ],
            [
                "/////wAAAAoAAAABAAAAAAABAAAAAQAAAEwAAAAAAAAAAAAAAED/////An0Eqr4AAAAAAAAAAAAAAAAACgAAAAAAAAAK//////////////////8AAAABHAAAAAZrZXkKdmFsdWUA",
                "AP//AAAACgIBAgAAAAFNAAAAAAAAAAAAAABA/////wJ9BKq+AAAAAAAAAAAAAAAAAAoAAAAAAAAACv//////////////////AAAAARwAAAAGa2V5CnZhbHVlAAAAAA==",
                "AP//AAAACgIfcSabe9bsAoo7g1NE9oJaAgAAAAFNAAAAAAAAAAAAAABA/////wJ9BKq+AAAAAAAAAAAAAAAAAAoAAAAAAAAACv//////////////////AAAAARwAAAAGa2V5CnZhbHVlAAAAAA==",
            ],
        ];
        let id = Uuid::from_u128(0x1f71269b_7bd6_ec02_8a3b_835344f6825a);
        let cases = [
            ("", id, 9, 1, 5000, None, b"a".as_slice()),
            ("topic", Uuid::nil(), 9, 1, 5000, None, b"a"),
            ("", id, 1, -1, 10, Some(b"key".as_slice()), b"value"),
        ];
        assert_eq!(ProduceRequest::VERSIONS.min, 3);
        assert_eq!(ProduceRequest::VERSIONS.max, 13);
        for ((name, id, partition, acks, ms, key, value), bodies) in cases.into_iter().zip(expected)
        {
            let mut records = BatchBuilder::default();
            records.push(10, key, Some(value));
            let batch = records.finish(KafkaCompression::None, Stamp::NONE).unwrap();
            for version in 3..=13 {
                let mut body = ProduceBody::new(version, None, acks, Duration::from_millis(ms), 1);
                body.topic(name, id, 1);
                body.batch(partition, batch.clone());
                body.end_topic();
                let wire = match version {
                    3..=8 => bodies[0],
                    9..=12 => bodies[1],
                    _ => bodies[2],
                };
                assert_eq!(
                    body.finish().concat(),
                    STANDARD.decode(wire).unwrap(),
                    "v{version}, partition {partition}, id {id}"
                );
            }
        }
    }

    #[test]
    fn it_is_what_kafka_protocol_writes() {
        let topics = [
            ("a", vec![(0, 5), (7, 300)]),
            ("long-name", vec![(1, 20_000)]),
        ];
        for version in ProduceRequest::VERSIONS.min..=ProduceRequest::VERSIONS.max {
            for txn_id in [None, Some("txn")] {
                let id = |name: &str| match version {
                    13.. => Uuid::from_u128(name.len() as u128),
                    _ => Uuid::nil(),
                };
                let timeout = Duration::from_secs(30);
                let mut body = ProduceBody::new(version, txn_id, -1, timeout, topics.len());
                let mut data = Vec::new();
                for (name, parts) in &topics {
                    body.topic(name, id(name), parts.len());
                    let mut all = Vec::new();
                    for (partition, size) in parts {
                        let batch = Bytes::from(vec![7; *size]);
                        body.batch(*partition, batch.clone());
                        let p = PartitionProduceData::default().with_index(*partition);
                        all.push(p.with_records(Some(batch)));
                    }
                    body.end_topic();
                    let t = TopicProduceData::default().with_partition_data(all);
                    data.push(match version {
                        13.. => t.with_topic_id(id(name)),
                        _ => t.with_name(topic_name(name)),
                    });
                }
                let req = ProduceRequest::default()
                    .with_transactional_id(txn_id.map(|id| TransactionalId(str_bytes(id))))
                    .with_acks(-1)
                    .with_timeout_ms(30_000)
                    .with_topic_data(data);
                let mut expected = BytesMut::new();
                req.encode(&mut expected, version).unwrap();
                assert_eq!(body.finish().concat(), expected, "version {version}");
            }
        }
    }
}
