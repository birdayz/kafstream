# 11 Kafka client

Our own, in `crates/kafka-client`. **This is the one that counts**: other projects use it from here, and what
they need is added here (K-17).

**K-29** (done) On Linux and macOS the `send` example reports CPU time per record for the whole
producer process, not elapsed time. Failure to read the clock is an error, not a zero measurement.
Checked by `send.rs::process_clock_counts_work`.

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
Forwarding or removing another header preserves the encoded value, including null versus empty.
Checked by `records.rs::headers_survive`, `records.rs::malformed_headers_invalidate_record` and
`records.rs::duplicate_and_nullable_headers` and `functions.rs::null_and_empty_headers_stay_different`.

**K-5** (done) Consumer groups use the classic protocol, with our own assignor for tasks.
Checked by `assign.rs::more_instances_than_tasks`.

*Why:* it works with every broker, and a rebalance does not stop our tasks (R-2). That is the main thing that
the newer protocols are better at.

**K-15** (done) If the group will never take a member, the application ends with the error: another protocol in
the same group, a session timeout that the broker does not allow, no permission, or a group that is full.
Everything else is tried again. A member that stops says goodbye, so that the others do not wait until its
session is over. If the coordinator moves, retry a temporary lookup failure with backoff for about
30 seconds before counting the request as failed. During this wait the member keeps its assignment and
no attempt to leave is used up. Proven by `ConsumerTimers.lean::lookup_retries_keep_request`.
Checked by `network.rs::a_moving_coordinator_does_not_cost_membership_or_leave_attempts`,
`conformance.rs::simulated_kafka`, `conformance.rs::redpanda`, `conformance.rs::apache_kafka`.

*Why:* these were tried again forever, and only the log said so.

**K-14** (done) A connection is opened by a task of its own, and not by the one who needs it. So it does not
matter if somebody asks for a connection and then does something else for a while. A shared dial ends when
its lane or client goes away. The last fetcher, stream or queue stops discovery. A connection, its outstanding
replies and pending write receipts keep both socket halves alive. Dropping the last owner cancels the I/O
task, even when the peer never answers (H-7).
Proven by `ConnectionClose.lean::reply_keeps_socket` and `ConnectionClose.lean::no_owner_closes_socket`.
Checked by `network.rs::a_connection_does_not_depend_on_who_asked_first`,
`network.rs::an_unpolled_caller_does_not_hold_up_a_successful_connection`,
`network.rs::abandoned_connections_do_not_start`, `network.rs::dropping_the_last_subscription_stops_discovery`,
`conn.rs::the_last_reply_closes_both_halves` and `conn.rs::an_abandoned_reply_does_not_wait_for_the_peer`.

*Why it is a rule:* only one can connect to a broker at a time. When it was the first one who asked, and nobody
polled it any more, all others waited for it forever. A task could neither start nor stop. The simulation found
it.

A name is tried with the addresses of one kind, one after the other. As with Java's defaults, that is IPv4
if it has any, whatever the system lists first, so localhost reaches a broker that only listens on IPv4. Checked by
`network.rs::a_name_with_both_kinds_is_ipv4`, `network.rs::localhost_prefers_ipv4`
and `network.rs::the_first_address_says_which_kind_is_used`.

Rust still starts with ApiVersions v4; Java 4.4.0 starts with v5. Both can retry at the
advertised maximum through v5. A v5 retry carries the client software name and version,
with cluster and node IDs unset (null and -1). Known-broker identity checks remain open.
On a new connection, only a successful `ApiVersions` answer lets the client proceed. Decode the reply
at the requested version, then at v0 if decoding failed. If neither works it is a protocol error.
`UnsupportedVersion` above version zero asks again on that connection at the advertised maximum, or at
zero if no version is given. Every other refusal, including `UnsupportedVersion` at zero, disconnects.
The waiting request follows its ordinary retry and timeout rules. Direct and Admin ApiVersions
calls use the same decoding fallback, but return the v0 result to the caller instead of repeating
the setup negotiation. Other response types never try a v0 body after a decode error.
Checked by `network.rs::explicit_api_versions_accepts_a_v0_reply`.

From v2, a positive `ApiVersions` throttle starts on receipt, even for an explicit request
whose caller drops the reply. A v0 fallback response has no throttle. As in Java 4.4.0,
only the internal version probe can retry without waiting for the throttle: its decision uses
channel readiness, not readiness for ordinary requests. Keep the latest throttle deadline
across probe replies. After negotiation, ordinary requests including explicit `ApiVersions`
wait for that deadline. The existing connection setup deadline still applies.
Proven by `KafkaVersions.lean::probe_preserves_throttle`.
Checked by `network.rs::api_versions_throttles_on_receipt` and
`network.rs::a_probe_retry_preserves_the_throttle`.

If the advertised version cannot be encoded, neither client sends a retry on that connection. Java 4.1.1
has already stopped its connection setup timer. It can remain in `CHECKING_API_VERSIONS` while the
call times out. Our setup deadline still bounds the entire attempt so that one broker cannot hold the
shared connection task forever. This can cause an earlier reconnect than in Java (K-19).
Proven by `KafkaVersions.lean::refusal_before_ready`, `KafkaVersions.lean::zero_refusal_disconnects` and
`KafkaVersions.lean::unencodable_retry_stays_pending`.
Checked by `network.rs::a_broker_that_does_not_say_its_versions`,
`network.rs::a_broker_that_does_not_know_our_way_to_ask_for_versions`,
`network.rs::an_impossible_version_sends_no_retry`,
`network.rs::a_version_reply_can_be_in_the_requested_version_or_zero_but_not_empty` and
`histories.rs::a_version_probe_cannot_fence_a_transactional_group_member`.

*Why:* the broker has not seen the waiting request. In seed 22561 a `ProducerFenced` error from the
version probe used to stop a static member from leaving the group.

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

**K-7** (done) TLS, and SASL with PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER, with `ClientConfig::security`,
the settings of Java (K-22) or the variables of `Security::from_env`. A broker must have a certificate for its name
from somebody that we trust. With SCRAM, it must also show that it knows the password, and it cannot ask for so few
rounds that the password is easy to guess. The client checks the broker's SCRAM signature in constant time,
rejects malformed SCRAM extensions, and rejects bearer tokens whose trimmed value does not match RFC 6750.
What a broker or we refuse during TLS and the login is final. A connection that breaks meanwhile is tried again.
During the reconnect delay after a refusal, a request to that broker on the same lane gets the same error at
once. It does not wait for another login. A connection that still works takes precedence, even if its replacement
was refused. Once the delay ends, the refusal does not block a new login.
Proven by `KafkaVersions.lean::refusal_only_during_backoff`.

Tokens for OAUTHBEARER are renewed in the background before they expire. If a login ends after some time, the client
opens another connection after 80 to 90% of it, and uses the old one until the new one is there. A producer moves only
when all answers on the old one have come, so its batches stay in order.
Checked by `scram.rs::scram_messages_are_those_of_the_rfc`, `scram.rs::a_broker_cannot_make_it_easy_for_itself`,
`sasl.rs::invalid_scram_server_signature`, `network.rs::a_refused_login_applies_during_reconnect_backoff`,
`network.rs::a_refused_replacement_does_not_spoil_the_old_login`,
`mod.rs::the_environment_says_how_to_connect`, `ssl.rs::certificates_of_strangers_and_old_ones_are_refused`,
`ssl.rs::a_handshake_that_breaks_is_tried_again`, `sasl.rs::wrong_users_and_passwords`,
`sasl.rs::tokens_of_a_function`, `logins.rs::no_request_is_lost_or_late`, `logins.rs::a_producer_goes_on`,
`kafka_client.rs::clients_log_in_with_a_password`, `kafka_client.rs::connections_are_encrypted`,
`conformance.rs::apache_sasl`, `secured.rs::apache_with_tls`, `secured.rs::apache_with_everything` and
`secured.rs::apache_with_a_token_of_a_provider`.

*Why not a second login on the same connection (KIP-368):* it would need a pause of all requests for two or three
round trips. A new connection needs more of them, but nobody waits for it.

**K-8** (done) **What is not acknowledged is sent again.** When a leader moves, a connection breaks, an answer
does not come or replicas are missing, the producer sends the same batches again, to the leader of now. The
transaction goes on, and no result is taken back (O-45). After 30 seconds it gives up, and the task goes back to
its last checkpoint. So it does right away after any other error, such as another owner.

- It is the **same batch with the same sequence number**. The broker recognizes it if it has it already.
- If a batch of a partition fails, nothing new goes there. When all requests with its batches have ended, those
  that are missing are sent again in their order.
- At most **5 batches of a partition** are without an answer, because a broker recognizes only the last 5.
- An idempotent producer waits for the first batch of a partition and producer identity to be acknowledged before
  it pipelines that partition, except with Kafka 4 transactions, where the broker checks the first sequence.
  Otherwise Apache Kafka 4.1.1 can accept a higher sequence number as the first one if an
  earlier request was refused before the broker knew the producer. Sending the earlier batch with a new epoch
  after that would write the records out of order. If a batch really is refused out of sequence after a later
  one is acknowledged, report the error rather than repeating the earlier batch with a new number.
- A final refusal of a transactional retry says nothing about an earlier attempt. For example, the first
  attempt can have been written before a replica failed. An unsent request or a failure before append, such
  as a coordinator still loading, cannot have done this. Once an attempt may have been written, do not split
  the batch on a later size error. Even during commit or abort, do not move later batches into that range
  of sequence numbers. Unless a later acknowledgement settles the gap, the next
  transaction needs a new epoch. If the broker cannot provide one, stop. Java 4.1.1 can reuse the numbers
  if the retry limit was not reached. The broker can then acknowledge different records as duplicates.
- A caller that stops waiting loses nothing: a batch that has a sequence number is sent by whoever comes next.
- An abort or a commit waits until everything is acknowledged. A copy that arrives later cannot append
  the same batch again, but it can affect verification of the next batch (K-16).

The proof does not cover renumbering outstanding nontransactional retries after a refusal in the same
flight. Even with idempotence enabled this can duplicate a record after an ambiguous append or lost replies
(K-26, sweep at `79d6bd9`, seeds 13634, 16841, 29650, 57854, 62677, 75036, 155688 and 160717).

Proven by `Resend.lean::refused_retry_does_not_reuse_numbers`, `Resend.lean::in_order`, `Resend.lean::complete`, `Resend.lean::late_copies_do_nothing` and
`Resend.lean::way_forward` and `Resend.lean::a_new_producer_cannot_start_with_a_gap`.
Checked by `cold.rs::a_refused_retry_cannot_acknowledge_different_records`,
`cold.rs::a_transactional_batch_that_may_be_written_cannot_be_split`,
`end.rs::a_refused_retry_without_epoch_support_stops_the_producer`,
`histories.rs::a_failed_retry_does_not_free_an_earlier_append`, `producer.rs::every_batch_is_there_once_and_in_order`,
`early.rs::a_moving_cluster_takes_nothing_back`, `producer.rs::a_lost_answer_that_counts_as_written_is_found`,
`producer.rs::more_batches_than_a_broker_recognizes_are_found`, `sim.rs::output_is_correct_after_any_faults`,
`cold.rs::a_record_producer_acks_its_first_batch_before_pipelining`,
`cold.rs::a_batch_producer_acks_its_first_batch_before_pipelining` and
`idempotence.rs::a_refused_batch_must_not_be_written_after_a_later_one`.

Tried with three brokers of Apache Kafka 4.1.1 and `dev/rolling.sh`: six restarts of brokers within a minute, no
restart of a task, 6,000,000 orders exactly once. Before this rule, two tasks restarted.

*Why not a restart:* that was the rule before, and it is right as well. But every update of the brokers moves
all leaders. With early results, readers would see it each time.

**K-28** (done) **An idempotent batch can have a last time to write it** (L-4). `send_until` takes
an exclusive deadline on the Tokio clock. It belongs to the batch, including unsent batches after
cancellation. A retry keeps its bytes, sequence number and deadline. A later call with a new deadline
cannot extend that of an earlier batch. Requests written together use the earliest deadline for that write.
Do not start a socket write, including a partial write or TLS flush, at or after the deadline. Reject
expired requests still in the queue. If writing has started, close the connection on expiry rather than
finishing the frame. An acknowledgement can come later. With socket patience configured, the connection
stops accepting the answer at the deadline plus patience, even during throttling or when the answer
and the timer become ready together. Bytes already given to the transport cannot be taken back.
A bound on when they can affect the log still needs the network and broker assumptions of L-4.

If a batch still needs writing when its deadline expires, the producer fails rather than leaving a gap.
After `flush` has confirmed all batches, `seal` permanently disallows sends on that producer (L-5).
It cannot succeed with any unacknowledged batches. Late copies of an acknowledged batch are duplicates (K-8).
Proven by `Resend.lean::no_late_retry`, `Resend.lean::seal_requires_acknowledgements` and
`Resend.lean::sealed_cannot_write`.
Checked by `network.rs::a_retry_keeps_the_original_deadline`, `network.rs::an_unsent_batch_keeps_its_deadline`,
`network.rs::sealing_requires_all_acknowledgements`, `network.rs::patience_bounds_a_silent_produce`,
`conn.rs::an_expired_socket_is_not_polled`, `conn.rs::an_overdue_answer_cannot_beat_the_timer`,
`network.rs::a_write_that_cannot_finish_before_its_deadline_closes_the_connection` and
`conformance.rs::a_lost_reply_allows_a_retry_before_sealing`.

**K-16** (done) **An old request has no effect on the next transaction.** "Add these offsets" and "commit" are
sent again as well if no answer comes, but they have no sequence number. So:

- If a request to a coordinator got no answer, the producer takes a **new epoch** when the transaction has
  ended. A copy that arrives later has the old one, and is refused.
- The same rule applies to a transactional Produce without an answer, even if a retry succeeds. It applies
  to first attempts and retries, for batch and record producers. With legacy transactions a broker
  can remember the lowest sequence of an old copy during verification, before rejecting it. That can block
  the first batch of the next transaction, even if all the data was committed in order. With a new epoch
  the first sequence is zero and the old copy cannot lower it. A broker error reply is not a lost request.
- When the broker confirms a commit or abort, that result stands. Failure to renew after a lost request
  blocks the next transaction. Report it on the next use, not as a failure of the transaction already ended.
- A new owner first ends an **empty transaction** with its group. After that, no offsets of its predecessors are
  pending, and none can come any more.
- With the transactions of Kafka 4 (K-25), each transaction has an epoch of its own, and the group asks the
  coordinator before it takes offsets. So no extra renewal or empty transaction is necessary.

Proven by `Resend.lean::accepted_is_right`, `Resend.lean::failed_renewal_stops_the_next_transaction` and
`KafkaTxnVerification.lean::new_epoch_clears_the_old_floor`.
Checked by `conformance.rs::offsets_that_come_late_do_no_harm`,
`producer.rs::going_on_with_the_same_epoch_is_found`, `producer.rs::every_batch_is_there_once_and_in_order`,
`transactions_v2.rs::a_late_legacy_batch_blocks_the_next_sequence`,
`cold.rs::a_lost_retry_needs_a_new_epoch_only_for_legacy_transactions`,
`cold.rs::a_failed_renewal_cannot_undo_the_decision` and
`end.rs::a_retried_produce_can_still_arrive_after_the_marker`.

*Why it is a rule:* Kafka without transaction verification can take offsets after the transaction ends. Even
with verification, verification and the offset write are separate, so an already verified write can race a
marker. Kafka 4.1 refuses a fresh request after the marker has removed the enrollment, and Redpanda refuses
it after the group’s marker has closed its enrollment. A late write that is accepted can leave offsets pending
without another marker, so the next owner waits for them to be decided. A late "commit" is worse: it ends the next transaction in the middle. The simulation has found
the first one (seed 5001933). Kafka itself has solved both with a new epoch for each transaction
([KIP-890](https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense)), but
only from version 4.0 on, and for clients that use the new requests.

*What it costs:* two requests when a task starts, and one after a transaction with a lost answer.

*What stays:* the copy can arrive after the transaction has ended and before the new epoch. Then it begins an
empty one, and the coordinator refuses the new epoch as if we were an old producer. A copy of the
request for the new epoch can arrive in the next transaction as well, and then the coordinator takes it for a new
owner. Nothing wrong gets written, but the producer has to start again. In the simulation, where one in 2,000 requests is lost, that is about one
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
to another broker, metadata comes from there. A closed connection counts neither queued nor sent requests.
A writer that has taken a request off the channel but not yet counted it as sent must stop if close wins that race.
Proven by `ConnectionClose.lean::close_clears_pending` and `ConnectionClose.lean::closing_wins_writer_race`.
Checked by `conformance.rs::a_silent_connection_is_closed`, `network.rs::closing_clears_queued_and_sent_requests`
and `conn.rs::the_writer_stops_if_close_wins_the_accounting_race`.

**K-12** (done) When creating a topic succeeds, all of its partitions accept records.
Checked by `conformance.rs::simulated_kafka`, `conformance.rs::apache_kafka`.

*Why it is a rule:* Kafka names a leader some moments before it accepts anything, so the first records failed.
Redpanda does not do that.

**K-18** (done) **A run of the client can be repeated from its seed**, down to each byte on the network and its
time. A `Network` must supply connections, random numbers and the wall clock. Only `Tcp` takes the latter
two from the operating system. Simulated networks and wrappers must use their own world. Timers and the
choices of `select!` come from Tokio. The client starts no threads and no runtime. A feature is only done when the
simulated Kafka has it as well, with its faults.
Checked by `client.rs::the_same_seed_does_the_same`, `client.rs::what_is_committed_is_read_once_and_in_order` and
`ssl.rs::the_same_seed_does_the_same_with_tls`.
The simulated cluster can require logins and expire them (D-21), and speak TLS with certificates from the seed.

**K-20** (done) **Producers do not wait for each other.** Each has a connection of its own to each broker that it
needs, also for its transactions, until there are 32 of them. More producers share those 32. A producer holds
its lane until it shuts down. When the last producer using a lane shuts down, its pending dials are canceled
and its connections drain and close. A dial from the released lane cannot install a connection if the lane is reused.
Proven by `ProducerLanes.lean::shared_release_keeps_connection`, `ProducerLanes.lean::last_release_closes_connection`
and `ProducerLanes.lean::released_dial_cannot_install`.
Checked by `client.rs::producers_have_connections_of_their_own`, `network.rs::a_producer_lane_ends_after_its_last_producer`
and `network.rs::a_released_producer_lane_cancels_its_dial`.

*Why:* Apache Kafka works on one request of a connection at a time, and with `acks=all` that takes until all
replicas have it. 200 producers with batches of 1 KB wrote 2,400 batches per second over one connection, 17,800
over 8, 59,300 over 32, and 55,300 over 64. Several transactional producers cannot share a request instead,
because it names one transaction.

**K-19** (building) **It behaves like the Java client of Apache Kafka**, 4.4.0, towards the brokers and
towards the application: the same defaults, the same reaction to each error, the same result of an assignment.
Target the latest stable upstream release, currently Java 4.4.0. Pin the source, mixed-group tests and interop client to
that release for reproducibility. Check disputed behaviour against that release,
including bugs. Distinguish client actions from broker replies and application choices. Record any difference
as a parity gap, even if a correctness rule requires it (K-8). Matching Java never waives a correctness
rule or turns a failed history check into a pass (K-26). Results labeled 4.1.1 describe that release;
they do not establish 4.4.0 parity. Recheck them against the new oracle before changing client behaviour.

How it does that is our own business: it is `async`, on tokio, without threads of its own. Every test of the
Java client is ported or skipped for a written reason, and `dev/java-tests.py` counts those that are open. Its
source is in `.reference/kafka-4.4.0` after `dev/java-client.sh`. The script checks the exact release and does not
replace local changes. `dev/java-tests.py --check` compares the inventory to that checkout without rewriting it.
Count matching test names, not verified equivalence. Keep removed names as provenance for older ports,
not coverage. A new test is open even if it matches an old wildcard skip; review it explicitly.

The [interop tests](../../dev/interop/README.md) run all three clients against Kafka 4.4.0 and Redpanda v26.3.2.
The brokers must keep the records until all three clients have read them, including records with old timestamps.

*Why:* it is a client for everybody, next to Java and librdkafka in the same groups and on the same topics. The
protocol says what a message looks like, but not what to do when. For that, the Java client is what brokers and
other clients are tested with.

**K-27** (building) **The assignors give a group the same partitions as those of the Java client**, whether a Java
member or one of ours leads it: `range`, `roundrobin`, `sticky` and `cooperative-sticky`, with racks. Where Java
depends on the order of a hash map, we take the same order, and a leader remembers the highest generation that it
has seen, as Java's does. These observable differences are parity gaps under K-19:

- **A member without topics** (a pattern that matches nothing) gets nothing from the sticky assignors. Java can
  give it partitions, and it then joins again and again.
- **A claimed partition that is not there** (a topic that was created again with fewer partitions) is ignored.
  Java assigns it, assigns others twice, or throws.
- **An older owner that does not want the topic any more** gets nothing back from the sticky assignors. Java can
  give it the partition, or throws. We do as Java does as long as the partition moves on from there.
- **`cooperative-sticky` ends.** With racks and different subscriptions, Java can take a partition away in one
  round and give it back in the next, for ever. When the claims of an earlier round come back, everybody gets
  what was planned in the round before, which takes nothing away.
- **A static member that comes back does not strand a partition.** With `cooperative-sticky` a partition moves
  in two rebalances: its owner gives it up in the first and joins again, and the second assigns it. A static
  member that restarts in between has forgotten to join again, and the broker answers its new join from the
  stable group. Java 4.4.0 then leaves the partition without an owner until something else triggers a
  rebalance. This is a bug, tracked in [upstream](../upstream/static-cooperative-restart.md). So a static
  member that has joined without a member ID asks DescribeGroups after its first sync. If a partition of one of
  its topics is neither assigned to nor claimed by any member of the stable group, nobody is going to ask for
  it, and the member joins again. A claimed partition is still on its way, so an ordinary handoff or restart
  costs no rebalance. A topic without metadata does not hide what is missing in the others; the member keeps
  looking until it has seen all of them. An answer about an earlier generation is dropped, and the member asks
  again after the next sync. Having asked to join again, it does not look a second time, so it cannot loop. If
  the group is not stable, another join is coming anyway. A broker that does not let it describe the group, or an assignment that it
  cannot read, leaves it as Java is. A custom assignor that leaves partitions out on purpose causes one more
  rebalance per start. A Java member that restarts still strands partitions until one of ours restarts or
  something else rebalances.
  Proven by `ConsumerGroup.lean::forgotten_partition_is_found`, `ConsumerGroup.lean::handoff_is_left_alone`,
  `ConsumerGroup.lean::complete_assignment_needs_nothing`, `ConsumerGroup.lean::a_rejoin_ends_the_look`,
  `ConsumerGroup.lean::done_stays_done`, `ConsumerGroup.lean::an_old_answer_asks_again` and
  `ConsumerGroup.lean::an_old_snapshot_is_not_used`.
  Checked by `coordinator.rs::an_answer_about_an_earlier_generation_is_asked_again`,
  `coordinator.rs::a_topic_that_cannot_be_seen_does_not_hide_the_others`,
  `coordinator.rs::what_was_taken_in_an_earlier_generation_is_not_used`,
  `coordinator.rs::what_members_say_may_be_missing_or_unreadable`,
  `coordinator.rs::a_topic_with_an_error_has_not_been_seen`,
  `consumer.rs::a_member_that_comes_back_is_refused_the_description_of_its_group`,
  `histories.rs::random_faults_refuse_descriptions_of_groups`, `coordinator.rs::forgotten_partitions_are_asked_for`,
  `coordinator.rs::only_a_static_member_looks_for_forgotten_partitions`,
  `coordinator.rs::looking_for_forgotten_partitions_is_tried_again`,
  `coordinator.rs::forgotten_partitions_are_only_known_with_the_metadata`,
  `consumer.rs::a_leader_that_comes_back_in_a_handoff_strands_nothing`,
  `consumer.rs::a_follower_that_comes_back_in_a_handoff_strands_nothing` and, against Kafka,
  `consumer_java.rs::a_restart_in_a_handoff_strands_nothing`.
- **A late join cannot strand a partition that the leader released.** Kafka can replace the leader's subscription
  with one from an older generation while it waits for the other members. If the cooperative leader sees its own
  older claim to a partition it no longer holds, it still uses the broker's claims for this assignment, just as
  Java does. But after a successful sync it joins again with its actual holdings. Otherwise no member may have
  anything left to revoke, and the partition can stay unassigned. Repeating the same stale generation does not
  start another round. A follower, a returning leader told to skip assignment, and an eager group do not do this.
  Proven by `ConsumerGroup.lean::repair_keeps_assignment` and `ConsumerGroup.lean::same_echo_does_not_loop`.
  Checked by `coordinator.rs::a_leader_refreshes_its_own_stale_claim_once` and
  `histories.rs::a_late_join_cannot_strand_a_revoked_partition`.

Before a classic leader sends an assignment, it waits for a new metadata answer if a group topic is new,
missing or has a topic-level error that marks metadata stale, such as `LEADER_NOT_AVAILABLE`. A cached error
is not enough to treat the topic as known. Use the new answer, even if the topic is still unavailable, and let
later metadata changes trigger another rebalance rather than wait for all topics to be healthy. A returning static
leader still obeys the broker's instruction to reuse an assignment.
Proven by `ConsumerGroup.lean::stale_topic_needs_a_new_answer` and
`ConsumerGroup.lean::the_new_answer_unblocks_assignment`.
Checked by `coordinator.rs::the_leader_refreshes_a_stale_group_topic_before_assigning` and
`histories.rs::a_transient_metadata_error_cannot_strand_a_static_group_topic`.

One more difference: a message with a negative length other than -1, or a name that is not UTF-8, is an error.
Java reads it. No client sends it.

Checked by `mod.rs::a_member_without_topics_gets_nothing`, `mod.rs::partitions_that_are_gone_are_forgotten`,
`mod.rs::an_older_owner_gets_its_partition_back`, `mod.rs::a_cooperative_group_comes_to_rest`,
`mod.rs::members_of_one_bucket_go_in_the_order_of_the_coordinator`,
`mod.rs::the_leader_remembers_the_highest_generation`, `mod.rs::partitions_go_back_in_the_order_of_java`,
`assignor.rs::random_groups` and `assignor.rs::malformed_messages_are_errors`.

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
