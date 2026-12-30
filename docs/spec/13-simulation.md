# 13 Simulation

The rules about *why* and *what for* are in [12](12-correctness.md). This is how the simulated world behaves. It
is in `crates/simulation`, and the cluster in `crates/kafka-sim`, so that clients can be tested alone.

## One world

**D-1** (done) A run is one tokio runtime with one thread and simulated time. When nobody has anything to do,
time jumps to the next timer. All randomness comes from one generator per run.
Checked by `sim.rs::the_same_seed_does_the_same`.

**D-2** (done) An **instance** is a complete `App` with a **host** of its own. All its connections and all its
object storage go through the host.
Checked by `sim.rs::output_is_correct_after_any_faults`.

| The host | Effect |
|---|---|
| crashes | Nothing gets in or out any more, for good. Requests that are on their way may or may not have an effect. Connections break at once, or are silent as after a power failure |
| hangs | Nothing gets in or out for some time, then everything goes on |
| is cut off | The same, but only between it and some brokers |

*Why not stop its tasks:* what a dead instance still computes cannot be seen from outside. Cutting it off has
the same effect, and needs no way to find all of its tasks.

## Kafka

Three brokers. The client speaks the real protocol with them, on connections that have a delay and keep their
order. Records are stored as the bytes that the producer has sent.

**D-3** (done) Partitions have a leader each, coordinators are on some broker, and both can move at any time.
Requests to the wrong broker get the error that Kafka gives. What was acknowledged is never lost, as with
`acks=all`.
Checked by `conformance.rs::a_moved_leader_is_found_again`.

**D-14** (done) **What makes a producer send again:** leaders move, brokers restart one after the other, a
connection breaks in the middle of requests or answers, and replicas are missing, before or after the leader has
stored a batch. What was sent on a connection that is lost can still arrive up to two seconds later, after the
same batch on a new connection.
Checked by `producer.rs::every_batch_is_there_once_and_in_order`.

**D-4** (done) **Transactions** have the steps of the real ones, because what happens between them matters:

- `EndTxn` is answered when the decision is made. The markers reach each partition and the group later, one by
  one, in any order. Until then, readers do not get the records, and `OffsetFetch` with `require_stable` asks to
  try again.
- `InitProducerId` for an ID with an open transaction aborts that one first, and fences its producer with a new
  epoch.
- A transaction that takes too long is aborted by the coordinator.
- The group takes offsets of a transaction that is over already, as Apache Kafka does (K-16).
- Partitions check the epoch and the sequence numbers of each batch, and recognize the last 5 of each producer.

Checked by `conformance.rs::simulated_kafka`.

**D-5** (done) **Groups** follow the classic protocol: joining with a member ID, one member that assigns, static
members that come back without a rebalance, sessions that expire.
Checked by `conformance.rs::simulated_kafka`.

**D-6** (done) What the client does not use is not there, and leads to an error in the simulation instead of a
guess.
No test: `Cluster::fail` ends the run.

**D-19** (done) A cluster picks its Kafka protocol era at startup: 2.1.1, 2.8.2, 3.9.1, or 4.1.1
(the default). It advertises only simulated APIs. Their ranges are the intersection of the release
ranges and the message versions the simulation handles. In particular, it does not serve the old wire
schemas removed from the protocol codec. One table is used both to advertise and to accept versions.
An unsupported request closes just its connection, without applying it. An unsupported `ApiVersions`
request instead gets `UNSUPPORTED_VERSION` encoded as v0; since Kafka 2.4 (KIP-511) this includes the
range for `ApiVersions` itself. The same connection can then retry.
Proven by `KafkaVersions.lean::unsupported_never_dispatches`.
Checked by `conformance.rs::api_versions_and_unknown_requests`, `conformance.rs::every_era_has_its_own_range`.

**D-7** (done) The test suite for V-13 is in `crates/kafka-sim/src/conformance.rs`. It runs in the simulation
with every `cargo test`, and with `--features containers` against Redpanda and Apache Kafka, in containers of
its own.
Checked by `conformance.rs::simulated_kafka`, `conformance.rs::redpanda`, `conformance.rs::apache_kafka`.

**D-20** (done) Tests can set a fixed throttle duration; the default is zero. When an answer carries a
throttle, it is sent immediately and the broker waits that long from when the answer was ready before
reading another request on that connection (KIP-219). Old wire versions without the field still wait
before reading again. Other connections are not held up. Stopping the broker still closes the connection.
Proven by `KafkaVersions.lean::muted_never_dispatches`.
Checked by `conformance.rs::quota_throttles_the_connection`, `conformance.rs::throttled_requests_do_not_run_early`.

**D-21** (done) Tests can require SASL. On such a connection, only version negotiation and the SASL
exchange are allowed before a successful login. `SaslHandshake` chooses PLAIN, SCRAM-SHA-256,
SCRAM-SHA-512, or OAUTHBEARER from those configured. PLAIN checks the password; SCRAM checks the client
proof and returns the server signature, with a reproducible salt and nonce. OAUTHBEARER checks a fixed test
token, not a token issuer. A bad login gets `SASL_AUTHENTICATION_FAILED` and closes the connection. The
successful `SaslAuthenticate` reply gives the configured lifetime (KIP-368); requests made on that connection
after expiry close it instead of running. A test can instead connect again. The default has no login or expiry.
Proven by `KafkaVersions.lean::no_application_before_login`, `KafkaVersions.lean::login_expires`.
Checked by `conformance.rs::sasl_logins`, `conformance.rs::the_sasl_session_ends`, `conformance.rs::simulated_sasl`.

**D-22** (done) A partition starts at leader epoch zero and advances it when its leader changes.
Metadata shows the current epoch; new batches carry the epoch in which they were appended. Fetch,
ListOffsets and OffsetForLeaderEpoch fence older epochs and report unknown newer epochs. Without a current
epoch they behave as before. OffsetForLeaderEpoch returns the epoch found and its exclusive end offset.
Fetch v12 and later can report a diverging epoch and exclusive end, before allowing a reader to fetch again.
A test can turn that off to get Redpanda’s behavior: ignore the last-fetched epoch and report
`OFFSET_OUT_OF_RANGE` beyond the end.
Only an explicit unclean election can shorten the log: it drops the suffix at a batch boundary, keeps the
prior epoch history of the retained prefix, and then elects the requested leader with a new epoch.
Proven by `KafkaVersions.lean::clean_election_keeps_log`, `KafkaVersions.lean::election_advances_epoch`.
Checked by `conformance.rs::leaders_fence_epochs`, `conformance.rs::an_unclean_election_diverges`.

**D-23** (done) Creating a topic gives it a new, nonzero topic ID, including when a name is reused after
`DeleteTopics`. Leadership moves do not change the ID. Metadata v10 and up returns it, and from v12 it can
look topics up by ID. Fetch and Produce use IDs instead of names from v13. An unknown ID gets
`UNKNOWN_TOPIC_ID`, not the partition of a newly created topic with the same name. An in-flight transaction
marker also belongs to the old identity, and must not go into a new incarnation of that partition.
Proven by `KafkaVersions.lean::recreated_topic_rejects_old_id`.
Checked by `conformance.rs::topic_ids_survive_no_name_reuse`, `conformance.rs::an_old_marker_skips_a_recreated_topic`.

**D-24** (done) Fetch v7 and later can open a broker-local incremental session (KIP-227). The session
remembers the last request for each partition, across TCP connections. A matching epoch applies its additions,
updates and forgets once, and advances the epoch. An unknown session or wrong epoch or topic-ID mode gets its
own error, without a change. A response sends only partitions with data, errors, a redirect or changed log
bounds. Partitions returning bytes to an incremental fetch go to the end of the session order. The request-wide byte ceiling can be
exceeded only by the first nonempty batch. Broker restarts lose their sessions; tests can also evict them.
Proven by `KafkaVersions.lean::stale_fetch_does_not_change_session`.
Checked by `conformance.rs::fetch_sessions_keep_requests`, `conformance.rs::a_fetch_respects_the_shared_byte_limit`,
`conformance.rs::evicted_fetch_sessions_are_not_reused`.

**D-25** (done) A test can set broker racks and turn on a rack-aware replica selector (KIP-392). When using
that topology, the requested replication factor limits the replicas; otherwise the existing simulated topics
have all brokers available for leadership moves. Fetch v11 and later can read a hosted follower. From a
leader in another rack, an in-sync hosted follower in the requested rack may be named as the preferred read
replica. That reply contains offsets but no records. With no suitable follower the leader serves the data.
Checked by `conformance.rs::rack_locals_serve_fetches`.

**D-26** (done) DeleteRecords advances the log start, never the log end. Existing records below that
start are no longer available; Fetch there returns `OFFSET_OUT_OF_RANGE` and ListOffsets earliest reports the
new start. A request to delete at a past start is a no-op, and one beyond the high water mark is refused.
Proven by `KafkaVersions.lean::deleting_keeps_the_log_end`.
Checked by `conformance.rs::deleted_records_are_not_fetchable`.

## Object storage

**D-8** (done) All instances share one store in memory. Every request takes some time, sometimes a lot. It can
fail before it has an effect, or after it.
Checked by `sim.rs::output_is_correct_after_any_faults`.

**D-17** (done) Databases write small files, from 100 bytes on, compact them every few seconds and delete what
is not needed any more after 5 to 60 seconds. So all of that happens during a run, together with crashes. The
times of the files are simulated. Sometimes SlateDB holds up a task until a compaction is done, for longer than
its transaction may take.
Checked by `sim.rs::output_is_correct_after_any_faults`.

*Why:* with the sizes of production, no run had enough data for a single compaction. And with the real time of
the files, runs would have been different on 15 January 2027, when the simulated time was over.

## Schema registry

**D-15** (done) A third of the runs have a schema registry with several nodes, sometimes one from before there
were GUIDs. It can be away for up to 45 seconds, which is longer than a client tries. A request or its answer
can get lost, or take 10 seconds. A node can be up to 2 seconds behind the one that takes new schemas. The
writers of the input have three versions of an Avro type, one of them with a reference, and register each right
before they use it. Some of their records cannot be read by anybody. In the end, each record of the output has
an ID that its subject has, each subject has one version no matter how many instances have started at the same
time, and the dead letters are those that nobody can read.
Checked by `sim.rs::output_is_correct_after_any_faults`,
`sim.rs::a_schema_that_is_not_everywhere_yet_and_counts_as_missing_is_found`.

## Clocks

**D-16** (done) In half of the runs, the clock of each host is ahead or behind, by up to 2 or 30 seconds. It can
be set to another time while the application runs. The input has timestamps for which the fastest clock is just
not too fast, so still no record may be late (T-3).
Checked by `sim.rs::output_is_correct_after_any_faults`.

## Strange input

**D-18** (done) A quarter of the runs have records with a value that nobody can read, without a value, and with
times that are missing, up to a minute late, hours in the future, in microseconds or nanoseconds, or the largest
number that there is. Each record that cannot be read, or whose time cannot be right (T-15), has to be a dead
letter exactly once, and the results have to be those of the others.
Checked by `sim.rs::output_is_correct_after_any_faults`.

## Iceberg

The server is the in-memory catalog with in-memory table files. An instance reaches both services through its
host. The request can fail before reaching the server. After a catalog commit has been sent, it can reach the
server independently of the caller: a timeout, lost answer, or takeover does not cancel it. The catalog checks
the requirements at the time it applies the update. The observer reads directly on the server side; its reads
are not subject to client faults.

Another program can publish a snapshot with the same rows, or put live rows from several tasks in one file. It
leaves the sink's table properties unchanged, and races with commits by the sink. Losing the local index is
represented by clearing the sink storage through the current owner, before the next request for its position.
Neither operation changes what the application owes the sink.

## Runs

**D-9** (done) A run has a topology, input, instances and faults, all from its seed. It has two phases:

1. Input arrives while faults happen.
2. The faults end, crashed instances come back, and all input has to be processed within ten simulated minutes
   (V-17).

Checked by `sim.rs::output_is_correct_after_any_faults`.

**D-10** (done) Then the committed output is compared with a reference (V-15). Only what does not depend on
timing can be compared as it is, so topologies are built from operators for which that is known: totals per key,
and streams whose records do not depend on their order.
Checked by `sim.rs::output_is_correct_without_faults`.

**D-11** (done) Known bugs for V-20 are in the code of the library, behind the feature `simulation` of the
`kstreams` crate. Without the feature, they cannot be switched on.
Checked by `sim.rs::dropping_entries_too_early_is_found`.
