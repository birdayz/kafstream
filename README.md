# kstreams-rs

Stream processing for Rust, as a library on top of Kafka. Topologies, tasks and co-partitioning work
like in Kafka Streams. State lives in SlateDB on object storage instead of changelog topics, and
topologies can write to Iceberg.

**Status:** just started, nothing usable yet. See [DESIGN.md](DESIGN.md).

| Crate | What it is |
|---|---|
| `kafka-client` | Our own Kafka client on `kafka-protocol`. So far compression, partitioners and group balancers; no networking yet. |

## License

`MIT OR Apache-2.0`, at your option. `kafka-client` also contains code ported from
[franz-go](https://github.com/twmb/franz-go), see
[LICENSE-franz-go](crates/kafka-client/LICENSE-franz-go).
