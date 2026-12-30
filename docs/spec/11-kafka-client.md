# 11 Kafka client

Our own, in `crates/kafka-client`. **This is the one that counts**: other projects use it from here, and what
they need is added here (K-17).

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

**K-4** (done) Header framing is checked with the record. Header names and values are decoded only when somebody
looks at them. Records without headers take the fast path, with no header decoding or allocation.
Checked by `records.rs::headers_survive`, `records.rs::malformed_headers_invalidate_record` and
`records.rs::duplicate_and_nullable_headers`.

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

**K-6** (done) Each task has a transactional producer. Many of them share the connections (K-20).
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
connection can overtake a request of the producer on the old one. Then the broker refuses it, and it is sent
again (K-8).

**K-8** (done) **What is not acknowledged is sent again.** When a leader moves, a connection breaks, an answer
does not come or replicas are missing, the producer sends the same batches again, to the leader of now. The
transaction goes on, and no result is taken back (O-45). After 30 seconds it gives up, and the task goes back to
its last checkpoint. So it does right away after any other error, such as another owner.

- It is the **same batch with the same sequence number**. The broker recognizes it if it has it already.
- If a batch of a partition fails, nothing new goes there. When all requests with its batches have ended, those
  that are missing are sent again in their order.
- At most **5 batches of a partition** are without an answer, because a broker recognizes only the last 5.
- An abort or a commit waits until everything is acknowledged. So a copy that arrives later is recognized, and
  does not get into the next transaction.

Proven by `Resend.lean::in_order`, `Resend.lean::complete`, `Resend.lean::late_copies_do_nothing` and
`Resend.lean::way_forward`.
Checked by `producer.rs::every_batch_is_there_once_and_in_order`,
`early.rs::a_moving_cluster_takes_nothing_back`, `producer.rs::a_lost_answer_that_counts_as_written_is_found`,
`producer.rs::more_batches_than_a_broker_recognizes_are_found` and `sim.rs::output_is_correct_after_any_faults`.

Tried with three brokers of Apache Kafka 4.1.1 and `dev/rolling.sh`: six restarts of brokers within a minute, no
restart of a task, 6,000,000 orders exactly once. Before this rule, two tasks restarted.

*Why not a restart:* that was the rule before, and it is right as well. But every update of the brokers moves
all leaders. With early results, readers would see it each time.

**K-16** (done) **An old request has no effect on the next transaction.** "Add these offsets" and "commit" are
sent again as well if no answer comes, but they have no sequence number. So:

- If a request to a coordinator got no answer, the producer takes a **new epoch** when the transaction has
  ended. A copy that arrives later has the old one, and is refused.
- A new owner first ends an **empty transaction** with its group. After that, no offsets of its predecessors are
  pending, and none can come any more.

Proven by `Resend.lean::accepted_is_right`.
Checked by `conformance.rs::offsets_that_come_late_do_no_harm`,
`producer.rs::going_on_with_the_same_epoch_is_found` and `producer.rs::every_batch_is_there_once_and_in_order`.

*Why it is a rule:* Apache Kafka 4.1 takes offsets for a transaction that is over already. Redpanda refuses
them. They stay pending, because nobody ends that transaction again, and the next owner waits forever for them
to be decided. A late "commit" is worse: it ends the next transaction in the middle. The simulation has found
the first one (seed 5001933). Kafka itself has solved both with a new epoch for each transaction
([KIP-890](https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense)), but
only from version 4.0 on, and for clients that use the new requests.

*What it costs:* two requests when a task starts, and one after a transaction with a lost answer.

*What stays:* the copy can arrive after the transaction has ended and before the new epoch. Then it begins an
empty one, and the coordinator refuses the new epoch as if we were an old producer. Nothing wrong gets written,
but the producer has to start again. In the simulation, where one in 2,000 requests is lost, that is about one
run in 300. The new transactions of Kafka 4 do not have this gap (K-25).

**K-9** (done) No code from the parts of mimir-rs that come from Grafana Mimir, because those are AGPL. Code
from franz-go is marked, and its license is included.
Checked by `LICENSE-franz-go`.

**K-10** (done) After any error of a partition, the client asks for its leader again. A leader that moves, or a
broker that goes away, costs a task no restart (K-8).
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

**K-18** (done) **A run of the client can be repeated from its seed**, down to each byte on the network and its
time. Connections and random numbers come from a `Network`, and time and the choices of `select!` from tokio, so
a simulation replaces all of them. The client starts no threads and no runtime. A feature is only done when the
simulated Kafka has it as well, with its faults.
Checked by `client.rs::the_same_seed_does_the_same` and `client.rs::what_is_committed_is_read_once_and_in_order`.
Not covered yet: TLS, which has random numbers and a clock of its own, and logins, because the simulated Kafka
does not ask for one.

**K-20** (done) **Producers do not wait for each other.** Each has a connection of its own to each broker that it
needs, also for its transactions, until there are 32 of them. More producers share those 32.
Checked by `client.rs::producers_have_connections_of_their_own`.

*Why:* Apache Kafka works on one request of a connection at a time, and with `acks=all` that takes until all
replicas have it. 200 producers with batches of 1 KB wrote 2,400 batches per second over one connection, 17,800
over 8, 59,300 over 32, and 55,300 over 64. Several transactional producers cannot share a request instead,
because it names one transaction.

**K-19** (building) **It behaves like the Java client of Apache Kafka**, 4.1.1 for now, towards the brokers and
towards the application: the same defaults, the same reaction to each error, the same result of an assignment.
How it does that is our own business: it is `async`, on tokio, without threads of its own. Every test of the
Java client is ported or skipped for a written reason, and `dev/java-tests.py` counts those that are open. Its
source is in `.reference/kafka` after `dev/java-client.sh`.

*Why:* it is a client for everybody, next to Java and librdkafka in the same groups and on the same topics. The
protocol says what a message looks like, but not what to do when. For that, the Java client is what brokers and
other clients are tested with.

## Other projects

**K-17** (planned) **mimir-rs uses this crate instead of its own client.** Decided on 2026-12-28, to be done
later. The crate depends on nothing else in this repository, so it needs no repository of its own.

| Project | Its client today | Plan |
|---|---|---|
| mimir-rs | its own, ported from Grafana Mimir (AGPL), with `kafka-protocol` 0.14 | uses this one |
| kaf | `krafka` with a small patch, behind the crate `kaf-client` | stays, because it needs most admin calls, AWS logins and the newer group types |

1. Compare what mimir-rs needs of the batch format and compression with what is here, and add what is missing.
2. Then connections, TLS and logins, and the partitioner.
3. mimir-rs switches over in a branch. Its tests that compare the traffic with the Go version have to stay
   green.

- **Code only goes from here to mimir-rs**, never back, because of its license (K-9).
- The upper half stays separate: mimir-rs has the retries and metrics of the Go version on purpose, and we have
  transactions (K-8, K-16).
