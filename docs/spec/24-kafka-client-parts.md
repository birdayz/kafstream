# 24 Parts of the Kafka client

What [11](11-kafka-client.md) promises, and which part does it. The Java client says how it behaves (K-19), and this
says how it is built.

**K-21** (building) **One task owns each piece of state, and decisions are pure functions.** A part is a state
machine: it gets events (a call, an answer, a time) and returns what to do next. It knows no network and no
clock, so tests of the Java client run on it directly. Around it is one tokio task that sends requests, waits and
passes events on. Handles for the application talk to that task and can be cloned, dropped and used from
anywhere. Dropping the last handle ends the task.

| Part | Does | Java |
|---|---|---|
| `conn` | one connection: requests in order, answers, versions, throttling | `NetworkClient`, `Selector`, `InFlightRequests` |
| `client` | finds brokers, leaders and coordinators; opens connections, waits between attempts | `Metadata`, `ClusterConnectionStates` |
| `security` | TLS and logins | `SslTransportLayer`, `SaslClientAuthenticator` |
| `records`, `compression` | the bytes of batches | `DefaultRecordBatch`, `MemoryRecords` |
| `producer` | `BatchProducer`: batches that somebody else has made, in order and once, transactions | `Sender`, `TransactionManager` |
| `send` | `Producer`: single records, chooses partitions, collects batches | `KafkaProducer`, `RecordAccumulator` |
| `fetcher` | batches of many partitions with few requests | `Fetcher`, `FetchSessionHandler` |
| `consumer` | `Consumer`: positions, resets, commits, groups | `KafkaConsumer`, `SubscriptionState`, `ConsumerCoordinator` |
| `assignor` | who gets which partition | `ConsumerPartitionAssignor` |
| `admin` | everything else that one can ask a broker | `KafkaAdminClient` |

**K-22** (building) **Settings have the names, defaults and limits of Java**, as fields of plain structs:
`linger.ms` is `linger: Duration`. They can also be read from pairs of names and values as in a properties file, and
an unknown name is an error. Where a Java default makes no sense for us, the rule and the documentation say so.

**K-23** (building) **`Producer::send` is one `async` function that returns when there is room, with a future for the
result.**

```rust
let producer = Producer::new(client, ProducerConfig::default()).await?;
let sent = producer.send(Record::new("orders").key("ann").value("tea")).await?; // waits if the memory is full
let at = sent.await?;                                                           // partition, offset and timestamp
```

**K-24** (building) **A `Consumer` belongs to one task of the application**, so its functions take `&mut self`, and there
is no `wakeup`: whoever stops waiting drops the future, and nothing is lost by that. Heartbeats go on meanwhile.
`max.poll.interval.ms` counts as in Java.

```rust
let mut consumer = Consumer::new(client, ConsumerConfig::group("billing"))?;
consumer.subscribe(["orders"]);
loop {
    let records = consumer.poll().await?;      // batches that are still packed, of one or more partitions
    for r in records.iter() { bill(r?)?; }
    consumer.commit().await?;
}
```

**K-25** (planned) **The newest protocol that both sides know.** Transactions of Kafka 4 (KIP-890), groups that the
broker assigns (KIP-848), topic IDs, fetch sessions. An older broker gets the older one, back to Kafka 2.1, as with Java.

**K-26** (building) **Random histories are checked, not only examples.** A seed makes up a cluster, a workload of
producers, consumers and admin calls, and faults at any point. Whatever happens, all of these hold:

1. What was acknowledged is there, once with an idempotent producer, and in the order of the calls for each partition.
2. What was not acknowledged is there at most once, and the caller has got an error.
3. A committed transaction is seen as a whole, and an aborted one by nobody with `read_committed`.
4. A group processes each record at least once, and its committed position never gets ahead of what was returned.
5. No partition belongs to two members of a cooperative group in the same generation.
6. When the faults end, everybody gets on within a bound. Nobody waits forever.
7. When all handles are dropped, no task and no connection is left.

Planted bugs show that each of them would be noticed (V-20). The same histories run against real brokers, without
the faults that only a simulation can make, and must give answers of the same kind. So the simulation cannot be
nicer than Kafka is.
