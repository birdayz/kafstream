# 11 Kafka client

Our own, in `crates/kafka-client`. It will be used by mimir-rs too.

**K-1** (done) Record batches are decoded and encoded by our own code, which borrows from the fetch buffer. All
other messages use the `kafka-protocol` crate.
Checked by `records.rs::kafka_protocol_reads_our_batches`.

*Why:* 12 ns per record instead of about 80 ns.

**K-2** (unproven) Records of aborted transactions are not returned.
Checked by `records.rs::aborted_transactions_are_hidden`.

**K-3** (done) Data that is malformed or corrupted is an error, never a panic.
Checked by `records.rs::malformed_records_do_not_panic`,
`records.rs::partial_batch_is_ignored_and_corruption_is_not`.

**K-4** (done) Headers are read and written, and cost nothing if there are none or nobody looks at them.
Checked by `records.rs::headers_survive`.

**K-5** (done) Consumer groups use the classic protocol, with our own assignor for tasks.
Checked by `assign.rs::more_instances_than_tasks`.

*Why:* it works with every broker, and a rebalance does not stop our tasks (R-2). That is the main thing that
the newer protocols are better at.

**K-13** (open) **Newer group protocols.** Looked at in December 2026:

- `consumer` (KIP-848): the broker assigns partitions, and clients cannot choose how. Our tasks need the same
  partition of several topics, and should not move without need. Redpanda has it, switched off by default and
  without static membership.
- `streams` (KIP-1071): the broker knows sub-topologies and assigns tasks. That is what we need. But in Kafka
  4.3 there is no static membership (R-4), and an application that reads a new topic has to start with a new
  group. Repartitioning (14) would be such a change as well. Redpanda does not mention it.

If these limits go away, `streams` is the one to use, with the classic protocol for brokers without it. Nothing
else has to change for that: offsets are committed without being a member in all three, and what protects us
from old owners are transactional IDs (C-6).

**K-6** (done) Each task has a transactional producer. All of them share the connections.
Checked by `crash.rs::at_random`.

*Why:* Kafka Streams went away from one producer per task because each was expensive. Here it is an ID and some
counters.

**K-7** (planned) TLS, and SASL with PLAIN, SCRAM and OAUTHBEARER.

**K-8** (planned) The producer retries after a lost connection. Today that costs a restart from the last
checkpoint.

**K-9** (done) No code from the parts of mimir-rs that come from Grafana Mimir, because those are AGPL. Code
from franz-go is marked, and its license is included.
Checked by `LICENSE-franz-go`.

**K-10** (done) After any error of a partition, the client asks for its leader again. A leader that moves, or a
broker that goes away, costs a task one restart.
Checked by `conformance.rs::a_moved_leader_is_found_again`.

*Why it is a rule:* the producer once kept the old leader, and its task restarted forever. The simulator found
it (seed 37).

**K-11** (done) A connection on which an answer does not come in time is closed. If there is an open connection
to another broker, metadata comes from there.
Checked by `conformance.rs::a_silent_connection_is_closed`.

**K-12** (done) When creating a topic succeeds, all of its partitions accept records.
Checked by `conformance.rs::simulated_kafka`, `conformance.rs::apache_kafka`.

*Why it is a rule:* Kafka names a leader some moments before it accepts anything, so the first records failed.
Redpanda does not do that.
