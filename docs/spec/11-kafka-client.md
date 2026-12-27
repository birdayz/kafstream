# 11 Kafka client

Our own, in `crates/kafka-client`. It will be used by mimir-rs too.

**K-1** (done) Record batches are decoded and encoded by our own code, which borrows from the fetch buffer. All
other messages use the `kafka-protocol` crate.
Checked by `records.rs::kafka_protocol_reads_our_batches`.

*Why:* 12 ns per record instead of about 80 ns.

**K-2** (done) Records of aborted transactions are not returned. Proven by
`Aborted.lean::exactly_the_committed`.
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

**K-15** (done) If the group will never take a member, the application ends with the error: another protocol in
the same group, a session timeout that the broker does not allow, no permission, or a group that is full.
Everything else is tried again. A member that stops says goodbye, so that the others do not wait until its
session is over.
Checked by `conformance.rs::simulated_kafka`, `conformance.rs::redpanda`, `conformance.rs::apache_kafka`.

*Why:* these were tried again forever, and only the log said so.

**K-14** (done) A connection is opened by a task of its own, and not by the one who needs it. So it does not
matter if somebody asks for a connection and then does something else for a while.
Checked by `client.rs::a_connection_does_not_depend_on_who_asked_first`.

*Why it is a rule:* only one can connect to a broker at a time. When it was the first one who asked, and nobody
polled it any more, all others waited for it forever. A task could neither start nor stop. The simulation found
it.

**K-13** (open) **Keep the classic group as the default.** Our comparison on Kafka 4.4.0 is in [the KIP-1071
experiment](../kip-1071.md). Both protocols moved the minimum number of tasks in that workload. Streams did not
assign a task to two members at once, but it usually had longer gaps on a scale-up. We can tolerate overlapping
owners (C-7), and Streams does not give us a correctness benefit.

- Kafka 4.4.0 accepts a Streams `instance.id`. A member can leave at epoch -2 and another member can come back
  with its assignment. A newcomer cannot take an unreleased instance ID from the old member, unlike our classic
  use of static membership (R-12).
- A Streams group cannot accept a changed source or add a new repartition generation (N-3). Kafka 4.4.0 replies
  `INVALID_REQUEST` (42), `Topology updates are not supported yet.` A fresh group can describe either topology,
  including both generations if they are declared from the start.
- Redpanda v26.3.2, with its standard settings, advertises neither StreamsGroupHeartbeat (88) nor
  ConsumerGroupHeartbeat (68). It closes the connection if sent a valid version-zero request for 68. The
  consumer protocol (KIP-848) assigns partitions rather than our co-partitioned tasks anyway.

Offsets for our tasks do not depend on group membership. A future change of group protocol would still use
transactional IDs to fence old owners (C-6).

**K-6** (done) Each task has a transactional producer. All of them share the connections.
Checked by `crash.rs::at_random`.

*Why:* Kafka Streams went away from one producer per task because each was expensive. Here it is an ID and some
counters.

**K-7** (done) TLS, and SASL with PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER, with `Config::security`
or the variables of `Security::from_env`. A broker must have a certificate for its name from somebody that we
trust. With SCRAM, it must also show that it knows the password, and it cannot ask for so few rounds that the
password is easy to guess. If a login ends after some time, new requests use a new connection after 80% of it,
because the broker closes the old one.
Checked by `security.rs::scram_messages_are_those_of_the_rfc`,
`security.rs::a_broker_cannot_make_it_easy_for_itself`, `security.rs::the_environment_says_how_to_connect`,
`kafka_client.rs::clients_log_in_with_a_password` and `kafka_client.rs::connections_are_encrypted`. No test:
OAUTHBEARER with a real broker and the end of a login, because the test brokers have no server for tokens.

*Why not a second login on the same connection (KIP-368):* it would need a pause of all requests. The new
connection can overtake a request of the producer on the old one. Then the broker refuses it, and the task goes
back to its last checkpoint.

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
