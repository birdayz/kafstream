# Kafka client interoperability tests

Run on a Linux host with Docker (the client containers use the host network):

```sh
cargo test --profile sim -p kafka-sim --features containers --test interop
```

The tests start fresh Apache Kafka 4.4.0 and Redpanda v26.3.2 brokers on dynamic ports. They build helper images for the Java client from Kafka 4.4.0 and librdkafka 2.15.1 via `confluent-kafka`. The helpers accept and return newline-delimited JSON; byte strings use hex so that null, empty, and arbitrary binary values stay distinct.

- `records_on_`: every combination of three producers and three consumers for each of the five codecs, including ordered duplicate headers, null and empty header values, tombstones, timestamps, and large payloads.
- `transactions_on_`: the same writers and readers, with both isolation levels and repeated commit/abort. A separate Rust transaction stays open while Java writes behind it, to check that the last stable offset holds back the later record.
- `producer_settings_on_`: Java-compatible keyed partitioning and broker-assigned log append timestamps.
- `offsets_on_`: manual offset commits and fetches by all client pairs, including leader epoch and a partition without a commit. Nonempty offset metadata is not covered; the Python binding does not reliably read it as length-delimited data.
- `classic_range_on_`: Rust in a classic range group with Java or librdkafka, with either client joining first and leading the group. Each member reads its own partition and the test checks both committed offsets.
