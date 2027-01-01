# 13 Simulation

The rules about *why* and *what for* are in [12](12-correctness.md). This is how the simulated world behaves. It
is in `crates/simulation`, and the cluster in `crates/kafka-sim`, so that clients can be tested alone.

## One world

**D-1** (done) A run is one tokio runtime with one thread and simulated time. When nobody has anything to do,
time jumps to the next timer. All randomness comes from one generator per run. The real machine decides only how
many runs can go on at once. Inside a run, an instance has four workers (H-3) and 2 GiB of memory unless the
simulation sets something else. The default machine reports four CPUs and no CPU time used or throttled (X-4):
simulated time stands still while code runs. So turns cost no time and ready tasks run in queue order. The
weights of H-4 are tested separately with fixed turn durations.
Checked by `world.rs::a_simulation_never_asks_the_real_machine`, `sim.rs::the_same_seed_does_the_same` and
`telemetry.rs::an_application_can_be_watched`.

When a simulated host changes, a broker stops or a request can make progress, wake those waiting for that
change in registration order. Cancellation removes only that waiter, even across batches of wakeups.
Listen before checking the state and check again after a wakeup. A connection waiting for a broker to stop
checks the same live brokers as a new connection. A new record alone does not wake it. The order matters:
whoever goes first draws the next random delay.
Proven by `SimWait.lean::wake_in_order` and `SimWait.lean::no_missed_change`.
Checked by `mod.rs::cluster_changes_wake_waiters_in_order`, `mod.rs::connections_wake_in_order` and
`mod.rs::hosts_wake_in_order`.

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
A refusal synthesized instead of forwarding a request still crosses the simulated link: one nominal hop
each way, measured from receipt of the request. A client can retry immediately, but it cannot receive an
unbounded number of replies in one clock tick. Proven by `ConsumerTimers.lean::refusals_advance_time`.
Checked by `tests.rs::a_refusal_crosses_the_link`.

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
  epoch. For a coordinator with transaction V2 enabled, this abort remembers the producer epoch that was fenced.
- A transaction that takes too long is aborted by the coordinator, with the same epoch fencing rule.
- To match committed offsets to a task's checkpoint, observers get the producer ID and epoch of the writer,
  not the epoch on the marker. With transaction V2, the marker already has the next epoch.
- An offset write that has passed transaction verification can still race a marker (K-16). A newly delivered
  request is not preverified: on Kafka 3.9 and 4.1 the coordinator refuses it after the enrolled transaction
  ends. The older simulator eras without verification can still exercise a fresh late write.
- Partitions check the epoch and the sequence numbers of each batch, and recognize the last 5 of each producer.

Checked by `conformance.rs::simulated_kafka`, `sim.rs::output_is_correct_after_any_faults`.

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
range for `ApiVersions` itself. The same connection can then retry. When changing this answer,
the fault link decodes the requested version first and falls back to v0 on a decode error. It
keeps the decoded version on the wire. A throttle fault on a v0 reply still mutes the link,
but cannot add a throttle field or break the connection.
Checked by `tests.rs::a_throttled_version_refusal_keeps_its_v0_body`.

For supported Apache Kafka `ApiVersions` requests before v3 there are no software fields. From v3 on,
both the client software name and version must start and end with an ASCII letter or digit. Only ASCII
letters, digits, dots and hyphens are allowed between them. Otherwise return `INVALID_REQUEST` in the
requested version with no API keys or features. The connection stays open. In a successful v3 response
omit supported feature ranges starting at zero, not their finalized levels. Version 4 includes those ranges.
Proven by `KafkaVersions.lean::unsupported_never_dispatches`, `KafkaVersions.lean::invalid_software_no_features`
and `KafkaVersions.lean::v3_hides_zero_minimum`.
Checked by `conformance.rs::api_versions_and_unknown_requests`, `conformance.rs::every_era_has_its_own_range`
and `conformance.rs::api_versions_software_fields`.

**D-7** (done) The test suite for V-13 is in `crates/kafka-sim/src/conformance.rs`. It runs in the simulation
with every `cargo test`, and with `--features containers` against Redpanda and Apache Kafka, in containers of
its own.
Checked by `conformance.rs::simulated_kafka`, `conformance.rs::redpanda`, `conformance.rs::apache_kafka`.

**D-20** (done) Tests can set a fixed throttle duration; the default is zero. When an answer carries a
throttle, it is sent immediately and the broker waits that long from when the answer was ready before
reading another request on that connection (KIP-219). Old wire versions without the field still wait
before reading again. Other connections are not held up. Stopping the broker still closes the connection.
The request quota depends on processing time, not request count. Probe with pipelined pairs for at most
ten seconds. A pair whose first response advertises no delay is not evidence of throttling. The first
positive sample must delay its already queued successor; never retry a failed delay check.
Proven by `KafkaVersions.lean::muted_never_dispatches`.
Checked by `conformance.rs::quota_throttles_the_connection`, `conformance.rs::throttled_requests_do_not_run_early`,
`conformance.rs::a_quota_can_take_several_requests_to_apply`.

**D-21** (done) Tests can require SASL. On such a connection, only version negotiation and the SASL
exchange are allowed before a successful login. `SaslHandshake` chooses PLAIN, SCRAM-SHA-256,
SCRAM-SHA-512, or OAUTHBEARER from those configured. PLAIN checks the password; SCRAM checks the client
proof and returns the server signature, with a reproducible salt and nonce. A test can ask the broker to send an
incorrect signature after accepting the client proof. OAUTHBEARER checks a fixed test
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
An ordinary `OFFSET_OUT_OF_RANGE` error from Apache Kafka has `-1` for the log bounds.
Redpanda mode ignores the last-fetched epoch and reports `OFFSET_OUT_OF_RANGE` beyond the end; that broker
returns the actual high water mark, stable offset and log start on an out-of-range partition.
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

**D-27** (done) OffsetCommit writes offsets without a transaction. An empty classic group accepts manual
commits; an active one checks the member, static instance, and generation, and does not take ordinary commits
while waiting for a SyncGroup assignment. Offsets carry metadata and the committed leader epoch, and a
transaction marker cannot overwrite an offset written later. OffsetDelete removes both visible and pending
offsets for the partition, but not while an active consumer group subscribes to its topic. In Redpanda mode,
a transaction marker may replace an ordinary commit written later. OffsetDelete removes the visible offset but
preserves the pending transactional write, which its commit marker can restore.
Proven by `RedpandaTxnParity.lean::marker_after_delete`.
Proven by `KafkaVersions.lean::late_marker_preserves_newer_offset`.
Checked by `conformance.rs::ordinary_offsets_and_classic_groups`, `conformance.rs::a_late_marker_cannot_replace_an_ordinary_commit`.

**D-28** (done) DescribeGroups returns the state, protocol and members of a classic group. ListGroups
lists groups of the broker that coordinates them, with optional state and type filters. CreatePartitions
increases an existing topic’s count without replacing the ID or any of its old partitions. A validation-only
request checks the same constraints but changes nothing.
Proven by `KafkaVersions.lean::growing_partitions_keeps_the_prefix`.
Checked by `conformance.rs::ordinary_offsets_and_classic_groups`, `conformance.rs::partition_count_can_grow`.

**D-29** (done) Tests can enable transaction V2 on Kafka 4.1 (KIP-890). ApiVersions then advertises
`transaction.version=2`. Produce v12 and later and TxnOffsetCommit v5 enlist the partition or group without
an Add request. EndTxn v5 changes the producer’s epoch, for an abort as well as a commit, and returns the
next identity. A repeated EndTxn has the same result while that completion is still current, without another
set of markers; if markers are still on the way the retry is told to wait. After new work starts, the old
identity cannot affect it. An empty abort may advance the epoch; an empty commit is refused. At epoch
rollover the markers still belong to the old producer ID, and the next request uses a fresh ID. The default
still uses transaction V1.

For V2 Produce, a leader that encounters `CONCURRENT_TRANSACTIONS` during verification retries
verification of the request before appending any batches. As in Kafka’s ReplicaManager with default
broker settings, it backs off 20 ms while elapsed verification time is below 100 ms. Each attempt
checks the current producer identity and leader again. The final result stands even if still concurrent;
no append or append fault is replayed. A stale producer alone does not trigger a retry.
Proven by `KafkaTxnVerification.lean::retry_only_before_deadline`.
Checked by `txn.rs::produce_rechecks_pending_markers`.
Proven by `KafkaVersions.lean::v2_changes_the_identity`, `KafkaVersions.lean::v2_retry_uses_the_same_identity`.
Checked by `transactions_v2.rs::transactions_v2_fence_the_previous_epoch`, `transactions_v2.rs::simulated_transactions_v2`,
`txn.rs::v2_rollover_marks_the_old_producer`.

**D-30** (done) ListOffsets can search the retained log for the first offset at or after a timestamp. It
returns the selected record’s timestamp and leader epoch. A max-timestamp query returns the offset at the
largest recorded timestamp. No match within the requested isolation level means offset, time and epoch
are all `-1`. Earliest-local is the same as earliest on a log without a remote tier. Latest-tiered returns the
same no-match result because there is no remote tier in this simulation. The special queries are accepted
only in wire versions that define them; other negative timestamps return `UNSUPPORTED_VERSION`. Versions
before v4 do not carry the returned leader epoch.
Proven by `KafkaVersions.lean::timestamp_lookup_respects_the_log_start`.
Checked by `list_offsets.rs::list_offsets_search_timestamps`.

**D-31** (done) The Kafka 4.1 simulator also runs KIP-848 consumer groups. Heartbeat and describe use
versions 0 and 1, on the coordinator of the named group. The broker advertises `group.version` level 1.
A join starts at epoch zero with an empty list of owned partitions, a rebalance timeout and a subscription.
Version 0 can allocate a missing member ID;
version 1 requires an ID, and adds a regular expression matching whole topic names. Explicit names and
resolved matches together form the subscription. Pattern and metadata changes are noticed after refresh.

- The group has an epoch, the target has an epoch, and each member knows its own epoch and previous one.
  Membership, subscriptions and subscribed partition metadata change the group epoch. The broker uses
  the members’ preferred assignor, defaulting to `uniform` if there is no preference or the votes tie.
  `range` lays out each topic in contiguous ranges; `uniform` balances load and tries to retain partitions.
- Heartbeats accept the current epoch, or the previous epoch with an explicit subset of the member's
  current assignment. Other epochs fence the member. A response reconciles only the calling member:
  the broker withholds revoked partitions from its reply and reserves them until the owner reports that it
  has dropped them, leaves, or expires. Nothing is given to two members at once. The broker sends a full
  assignment on joining, on a full refresh, or when that assigned set changes. Recomputing a member's
  assignment saves the epoch before that step even when its number stays the same. In particular, after
  a member has acknowledged its epoch while waiting for partitions, a delayed copy of its initial join
  must not receive the assignment in place of its next heartbeat. In contrast a delayed heartbeat at the
  current epoch can take it. A subsequent incremental heartbeat sees no change; a full request recovers it.
  Proven by `ConsumerGroup.lean::reconciliation_fences_an_old_join`. Checked by
  `consumer_groups.rs::consumer_groups_revoke_before_new_ownership` and
  `histories.rs::a_late_join_cannot_consume_the_assignment`.
- The heartbeat interval is 5 seconds and the session expires after 45 seconds. The rebalance timeout
  supplied by the member bounds how long it may take to acknowledge a revocation. Epoch −1 removes the
  member; epoch −2 parks a static member without releasing its assignment. A replacement can join the
  parked instance and take its assignment; a different ID cannot take over an active instance.
- Describe reports the group and target epochs, the assignor, empty/assigning/reconciling/stable state,
  and each member's epoch, subscription, current assignment and target assignment with names and IDs.
  Version 1 distinguishes modern and classic members.

Proven by `ConsumerGroup.lean::no_grant_without_explicit_ack` and `ConsumerGroup.lean::static_replacement_keeps_reservation`.
Checked by `consumer_groups.rs::consumer_groups_revoke_before_new_ownership`,
`consumer_groups.rs::consumer_static_members_can_pause_and_resume`, and `consumer.rs::an_expired_revocation_releases_its_partitions`.

**D-32** (done) OffsetCommit and OffsetFetch v9 on a modern member check the exact current epoch.
An older version cannot commit for a modern member. A stale modern epoch is not accepted even if the
member could still use it for a heartbeat. The non-member and administrative paths and the per-group
`require_stable` behavior still work. Both kinds of group, including transactions, share one offset store.
Proven by `ConsumerGroup.lean::heartbeat_recovery_does_not_allow_stale_commit`.
Checked by `consumer_groups.rs::consumer_groups_revoke_before_new_ownership`.

**D-33** (done) A compatible classic consumer group can become a modern group while its members
are still connected, preserving offsets, assignments, and generation on conversion. The old members can
continue using the classic protocol while they reconcile with the modern plan. Custom assignment data
prevents online migration. Empty groups can change protocol without losing offsets. Once the last modern
member has left or expired, surviving classic members can return to a classic group and rebalance.
Proven by `ConsumerGroup.lean::switching_protocol_keeps_offsets`.
Checked by `consumer_groups.rs::consumer_group_migration_keeps_offsets`.

**D-34** (done) A successful Produce with `acks=0` writes no response frame and leaves the connection open.
Apache Kafka closes the connection if any partition fails in that request; it never sends a Produce response
for `acks=0`. Other acknowledgment modes send partition responses. The broker rejects unsupported acks
before appending a batch; checksum failure on an otherwise admissible batch produces `CORRUPT_MESSAGE`
and does not change the log. This is separate from zero-length responses in raw SASL.
The fault injector follows the same rule. It forwards a late write but does not wait for an answer
when the request has `acks=0`. An injected error closes the connection without a reply, before
forwarding a refused write or after forwarding a write that takes effect.
Proven by `KafkaVersions.lean::unacknowledged_produce_never_replies` and `KafkaVersions.lean::late_write_waits_only_for_a_reply`.
Checked by `produce_wire.rs::produce_wire_outcomes` and `tests.rs::unacknowledged_faults`.

**D-35** (done) Classic group requests follow Kafka’s versioned validation and rebalance rules.

- JoinGroup v0 has no rebalance timeout. Use the session timeout for it before choosing the group protocol,
  including for the deadline to sync a classic member in a modern group. From v1 use the supplied timeout.

- Classic JoinGroup rejects an empty group ID and session timeouts outside Kafka 4.1.1's default inclusive range (6,000–1,800,000 ms) before coordinator/group lookup. A supplied member ID without a group is unknown. A new group requires a nonempty protocol type and at least one offered protocol; an active one requires the same type and a protocol common to the request and all current members. Rejected joins do not issue member IDs. Failed joins use an empty protocol name through v6 and a null protocol name in v7+.
- From v4 a dynamic join with an empty member ID and compatible protocols announces an ID without making it an active group member. The announcement expires at its session deadline; a valid repeat JoinGroup activates that ID. A successful LeaveGroup may remove either an announcement or an active member; the announcement is not a valid member for Heartbeat or SyncGroup. Non-initial rebalances can finish before their deadline only after all active members have joined and no IDs remain announced. The initial rebalance is configured with zero delay for the reference run.
- For a generation, each member votes for its first supported protocol among those advertised by every member. The most votes wins (simulator breaks tied votes by protocol name deterministically). Leader JoinGroup member metadata and DescribeGroups metadata use the selected protocol. A retry in CompletingRebalance, or a follower rejoining Stable, with identical protocol metadata returns the current generation. A Stable static member replacing its member ID keeps its old assignment/generation only if the selected protocol stays the same; from v9 a replaced leader sees itself and `skipAssignment`, and on older versions sees the old leader ID.
- While PreparingRebalance, a valid JoinGroup from an existing member replaces its selected-protocol subscription metadata. The broker treats it as opaque: an older request arriving last can restore an old cooperative ownership claim in the leader’s reply. Kafka 4.1 keeps only the last pending join for that member ID. A displaced request receives no reply, even after completion or leave. Its connection remains muted until it closes. In contrast, replacing a static member with a new ID completes its pending join with `FENCED_INSTANCE_ID` and the old member ID.
- When the fault injector delivers a request after the client disconnects, it closes the write half before reading any reply. That way even a muted connection sees the disconnect.
- Join/Sync/Heartbeat/Leave/Commit validate a supplied static instance against the group's instance-to-member mapping: no mapping means unknown member; a mapping to a different ID fences it. SyncGroup v5 requires protocol type and name before group lookup; otherwise identity, generation, and any supplied protocol values are checked in that order. Successful SyncGroup carries the negotiated protocol and assignment. Invalid protocol/generation and rejected offset commits do not renew member sessions.
- LeaveGroup rejects an empty group ID or wrong coordinator at the top level. Versions 3+ return one result per identity in order (including for absent groups), with optional instance-only removal; versions 0–2 put the single member result in the top-level error. Removing an active member triggers or advances reassignment. In Kafka 4.1, after processing all identities in a successful classic LeaveGroup, the group updates a non-initial rebalance before answering: if no pending IDs remain and every remaining member has joined, it advances the generation immediately. Removing the last member with no pending IDs therefore enters Empty before the next request can commit unmanaged offsets or delete the group.
- An ordinary offset commit for a nonexistent group with a nonnegative generation reports IllegalGeneration through v8 or GroupIdNotFound from v9. Unmanaged commits are allowed without membership in Empty; legacy unmanaged transactional commits also work in active classic groups. A generation, member, or instance supplied for an active group is validated. Invalid topic/partition is reported before coordinator/group checks; for an existing partition the group check precedes the metadata size check.
- DescribeGroups only includes the selected protocol name and member metadata/assignments in Stable. Missing groups are Dead; v6 includes GroupIdNotFound and the Kafka error message.
- In Kafka 4.1 a valid partition and an unmanaged commit that passes coordinator checks create a live simple group before metadata validation. This also applies to a verified transactional offset commit. Metadata longer than 4,096 UTF-16 code units fails that partition with `OFFSET_METADATA_TOO_LARGE` and writes no offset. If no partition succeeds, the new group is still there for member checks and DeleteGroups, but DescribeGroups and ListGroups cannot see it yet. A committed offset record on the same `__consumer_offsets` partition publishes the live group, even if the record is for a different group. The simulator uses Kafka’s default 50 partitions. Deletion removes the group from both views.
- A first classic JoinGroup that creates the group queues an empty metadata record even if it rejects the protocols or only announces a member ID. The reply can precede publication. With zero initial rebalance delay, a singleton can also get its generation before the group is listed. Model the default 5 ms `group.coordinator.append.linger.ms` on the simulated clock, starting with the first queued record on that partition. Later joins do not restart it. A committed assignment, an empty generation or a transaction marker also publishes the partition. Joining an already live group does not queue a creation record.

Proven by `ClassicGroupParity.lean::join_visibility_boundary`, `ClassicGroupParity.lean::join_does_not_extend_linger`.
Checked by `group.rs::join_precedes_catalog_publication`.

Proven by `ClassicGroupParity.lean::rejected_commit_is_live_but_unlisted`, `ClassicGroupParity.lean::only_its_shard_can_publish`, `ClassicGroupParity.lean::deleted_group_stays_absent`.
Checked by `parity_groups.rs::simple_group_publication` and `txn_offset_verification.rs::completed_legacy_transaction_rejects_a_fresh_offset_commit`.

Proven by `ClassicGroupParity.lean::new_join_owns_reply`, `ClassicGroupParity.lean::static_replacement_fences_old_join`, `ClassicGroupParity.lean::late_join_cannot_block_close`.
Checked by `tests.rs::late_join_closes_before_a_reply` and `histories.rs::transactional_consumers_get_on_after_faults`.
Proven by `ClassicGroupParity.lean::v0_can_sync_until_session_deadline`.
Checked by `group.rs::short_sessions_require_a_configured_broker`, `group.rs::join_timeouts_on_the_wire`,
`group.rs::join_protocol_name_on_the_wire` and `consumer_groups.rs::consumer_group_migration_keeps_offsets`.
Proven by `ClassicGroupParity.lean::below_minimum_preserves_member`, `ClassicGroupParity.lean::invalidTimeoutDoesNotChangeId`, `ClassicGroupParity.lean::last_leave_is_empty_before_next_request`.
For a stable static leader’s replacement, Redpanda returns the new member as leader with the selected
member metadata, even in versions 5–6; Apache through v8 instead reports the old leader without the member
list. Both retain generation and assignments.
Proven by `RedpandaGroupWire.lean::legacyLeaderDifference`.
Checked by `parity_groups.rs::classic_group_parity`, `parity_groups.rs::late_join_replaces_subscription`,
`parity_groups.rs::legacy_static_replacement_and_group_delete`, `parity_groups.rs::last_leave_can_immediately_delete_or_rejoin`.

**D-36** (done) Transaction requests validate the identity and enrollment before changing the log or committing offsets.

- An initialization has either both identity fields present or both set to `-1`. A missing transactional ID allocates an idempotent producer. An empty transactional ID is invalid; a named transaction accepts only `1..=900_000` ms (the broker's default maximum). Validation does not allocate or fence a producer on a bad request.
- With Kafka transaction V2, after a same-ID epoch bump on abort by the coordinator or after `EndTxn` v5, a subsequent InitProducerId specifying the immediately previous epoch returns the current identity without another bump. While markers are pending, it retries with `CONCURRENT_TRANSACTIONS`. A successful Init returns to Empty and discards the previous EndTxn retry outcome. An Init with no expected identity still bumps; one carrying neither the current nor the remembered epoch is fenced after the markers. In legacy coordinator mode an internally initiated abort does not remember the previous epoch for Init.
- InitProducerId never issues epoch 32,767 to a producer: it is reserved for fencing. When a settled identity has epoch 32,766 or 32,767, an Init without an expected identity, or with that exact current identity, allocates a new producer ID at epoch zero. A same-ID mismatched expected epoch at exhaustion returns Apache's `UNKNOWN_SERVER_ERROR` and does not allocate; this includes retrying with epoch 32,766 after an internal abort fenced it at 32,767. When an exact old identity requested a rotation, or `EndTxn` v5 rotated it, one Init replay with that old identity recovers the new identity without allocating again. Subsequent requests naming the old producer ID are fenced.
- `AddPartitionsToTxn` checks every requested partition before changing any transaction. If a partition is missing, it gets `UNKNOWN_TOPIC_OR_PARTITION`; eligible siblings get `OPERATION_NOT_ATTEMPTED`. With all partitions present, a coordinator/identity error applies to every partition. `PRODUCER_FENCED` is returned as `INVALID_PRODUCER_EPOCH` to InitProducerId v0–3 and AddPartitions/AddOffsets/EndTxn v0–1 clients.
- In the Kafka 4.1 simulator, `TxnOffsetCommit` checks each named partition before using the group coordinator. Legacy v0–4 verifies the transactional ID and producer, then requires `AddOffsetsToTxn` enrollment of the target group; v0–3 reports a missing enrollment as `INVALID_TXN_STATE`, v4 as `TRANSACTION_ABORTABLE`. The coordinator clears enrollment at completion, and a fresh verification after the marker refuses the write even at the same producer epoch. This does not revoke a write already admitted before the marker (K-16). V5 enlists the group on demand. An unmatched producer ID reports `INVALID_PRODUCER_ID_MAPPING`; a mismatched producer epoch reports `INVALID_PRODUCER_EPOCH` on the verify/implicit-offset paths. No invalid user partition stages an offset or enlists a group.
- Transactional membership is validated after verification/enrollment. No offsets are staged when it fails. A missing group rejects nonnegative generations with `ILLEGAL_GENERATION`. For existing classic groups, transactional commits may omit membership, but explicit member/instance fields are checked except for a negative generation against an empty group. Validation does not refresh the heartbeat or require the group to have finished rebalancing.
- Produce uses the same coordinator identity and enrollment checks, mapping missing enrollment to `INVALID_TXN_STATE` through v10 and `TRANSACTION_ABORTABLE` from v11, and mapping an in-progress transaction decision to `NOT_ENOUGH_REPLICAS` through v11. Implicit enlistment (v12+ with transaction v2) does not turn a wrong producer ID into a stale epoch. An EndTxn v5 with the wrong producer ID cannot complete a transaction.
- While a completion is pending, EndTxn v5 returns `CONCURRENT_TRANSACTIONS` before checking the producer ID,
  epoch or decision. This includes an abort at the epoch just returned by a commit (D-29). After completion,
  the same ID and exactly the preceding epoch count as a retry, even after an internal abort or a legacy
  EndTxn. Epoch `-1` precedes zero. The opposite decision returns `INVALID_TXN_STATE`. The same decision returns
  the current identity without writing new markers. Empty and Ongoing fence the previous epoch. A rollover also
  accepts the original producer ID and epoch that ended the transaction.

Proven by `KafkaVersions.lean::previous_epoch_cannot_reverse_a_decision`,
`KafkaVersions.lean::previous_epoch_waits_for_markers` and `KafkaVersions.lean::next_abort_waits_for_markers`.
Checked by `txn.rs::transaction_v2_end_requires_the_mapped_producer`,
`transactions_v2.rs::transactions_v2_fence_the_previous_epoch`,
`transactions_v2.rs::init_recovers_the_epoch_after_an_abort` and
`transactions_v2.rs::a_late_legacy_batch_blocks_the_next_sequence`.

Proven by `KafkaTxnVerification.lean::invalid_request_keeps_enrollment`, `KafkaTxnVerification.lean::accepted_stage_is_current` and `KafkaTxnVerification.lean::invalid_stage_keeps_enrollment`, `KafkaTxnVerification.lean::fresh_after_marker_cannot_stage`, `KafkaTxnVerification.lean::init_reuses_completed_fence_epoch`, `KafkaTxnVerification.lean::old_identity_recovers_rotation_once`.
Checked by `txn.rs::init_validation_precedes_fencing_and_allocation`, `txn_offset_verification.rs::completed_legacy_transaction_rejects_a_fresh_offset_commit`, `transactions_v2.rs::init_recovers_the_epoch_after_an_abort`, `txn.rs::init_rotates_before_the_reserved_epoch`, `txn.rs::init_after_fencing_the_last_epoch`.

**D-37** (done) CreateTopics checks the name, requested replication factor, partition count, and any manual
replica assignment before installing a topic. `-1` requests the broker default; an explicit assignment uses
`-1` for both count and replication. Assignments have consecutive partition indices, the same nonzero
number of distinct known brokers per partition, and a live broker in each partition. Apache checks an existing
topic before validating dimensions and prioritizes an invalid replication factor over an invalid partition count.
Redpanda validates dimensions before checking existence and prioritizes the partition count. Validation-only requests
leave the catalog unchanged. A successful response includes count and replication from v5 and the new
identity from v7. In the simple simulation topology, automatically assigned partitions still have all brokers
available for simulated leadership moves (D-25).
Metadata emits only fields defined by its response version. Tests can turn on automatic creation for missing
named topics; it is off by default. When on, Metadata before v4 can create implicitly; v4 and later require
`allow_auto_topic_creation`, and neither an all-topics nor a topic-ID query can create. The first request returns
`UNKNOWN_TOPIC_OR_PARTITION` on Apache 4.1, and the usual metadata retry discovers the new topic.
Proven by `KafkaVersions.lean::validate_only_does_not_create`.
Checked by `topic_admin_wire.rs::topic_admin_wire_versions`, `topic_admin_wire.rs::metadata_auto_creation_is_opt_in`.

**D-38** (done) A partition with no appended state for a producer accepts any nonnegative first sequence unless
 a transaction verification guard restricts it. Apache Kafka with transaction verification starts a guard for
 a transactional append before the coordinator check, when there is no matching open transaction on the
 partition. It does not start a guard for an epoch already fenced by the partition. The guard keeps the first
 verification mode (legacy or V2) until cleared, even if the request was rejected. It remembers the lowest
 attempted sequence at its highest observed epoch; a higher epoch resets the floor. An append cannot pass that
 floor, and with a V2 guard a cold producer must start at zero. Successful transactional data clears the guard.
 A marker also clears it unless it is a V2 guard already observing the marker's epoch. The guard is volatile
 and is discarded on leadership change or log rewind. An unconsumed guard expires after 24 hours (Kafka's
 default producer ID expiration).

If the partition knows the producer at a nonnegative epoch, a new epoch starts at sequence zero, and an
append at its current epoch must be the next sequence or match both sequence bounds of a remembered batch.
Apache Kafka 4.1 treats an entry at the wire sentinel epoch `-1` as having no initialized sequence: a new
non-duplicate append at the sentinel or the first append at a nonnegative epoch may start at any nonnegative
sequence unless restricted by a verification guard. This exception ends when the append records an initialized
epoch. An out-of-order append changes neither the durable producer state nor the log. Old epochs still fence (D-4).
Proven by `KafkaVersions.lean::rejected_append_keeps_producer_epoch`, `KafkaTxnVerification.lean::guard_does_not_forget_a_lower_attempt`, `KafkaTxnVerification.lean::v2_guard_requires_zero_on_cold_partition`, `KafkaVersions.lean::sentinel_does_not_establish_a_sequence`.
Checked by `produce_wire.rs::produce_wire_outcomes`, `transactions_v2.rs::produce_uses_the_first_verification_mode`.

**D-39** (done) Coordinator lookup and administration cover batched wire versions.

- FindCoordinator v0–3 returns one coordinator for the legacy key. From v4 through v6 it returns one entry per key in request order, including repeated keys, with the same coordinator as the corresponding legacy lookup. Group and transactional keys use their respective simulator routing functions. An unknown key type is `INVALID_REQUEST`; v4–5 also reject share keys. From v6 validate the Kafka `groupId:base64urlTopicId:partition` shape for share lookups; a valid share key reports `COORDINATOR_NOT_AVAILABLE` in the simulator, which does not host share group state. Invalid lookups have no broker endpoint.
- OffsetFetch v1–7 accepts one group, v8–9 a list; each gets its own coordinator error, and v9's member ID and epoch are immaterial for classic groups. A null topic array means all committed partitions; an empty array asks for none. Missing offsets, including from absent groups/topics, have offset/epoch -1, empty metadata, and no partition error. Stable reads never return an offset while an open transaction has a pending write to that partition; they report `UNSTABLE_OFFSET_COMMIT` instead. Version 1 places coordinator errors on requested partitions; v2–7 have a top-level error, and v8–9 carry it in the affected group's response.
- ListGroups v5 writes the group type as the lowercase wire value `classic` or `consumer`; type filters are case-insensitive. Earlier versions omit this field.
- DeleteGroups v0–2 returns one status for each distinct ID. Wrong coordinator returns `NOT_COORDINATOR`, an absent group returns `GROUP_ID_NOT_FOUND`, and a group outside `Empty` returns `NON_EMPTY_GROUP`. A successful deletion clears the group's committed and pending offsets, protocol and membership state; it leaves neither an active group nor offsets for a later transactional marker to publish. A recreated group never reuses IDs previously announced for it in the simulator. Redpanda evaluates repeated
group IDs in request order and gives each a result; a repeat after successful deletion finds the group gone.
An open transactional enrollment makes the group nonempty for Redpanda deletion even without members.
Proven by `RedpandaGroupWire.lean::repeatedDeletionSeesNewState`.

Proven by `CoordinatorBatchParity.lean::deletedOffsetsCannotBePublished`, `CoordinatorBatchParity.lean::stableFetchDoesNotRevealPending`.
Checked by `parity_groups.rs::coordinator_batch_parity`, `parity_groups.rs::legacy_static_replacement_and_group_delete`, `consumer_groups.rs::consumer_groups_revoke_before_new_ownership`.

**D-40** (done) Tests can choose a Redpanda wire mode while the default remains Apache Kafka. The mode uses
Redpanda v26.3.2’s request-version ranges, still intersected with the wire versions the simulator handles. It does
not advertise transaction V2. Its unsupported ApiVersions response includes the available ranges, without
changing the connection.

- A named transaction's explicit include and end operations distinguish stale epoch (same producer ID, lower epoch: `INVALID_PRODUCER_EPOCH`) from wrong mapping (different ID, higher epoch, or unknown transaction: `INVALID_PRODUCER_ID_MAPPING`). A valid empty EndTxn accepts either outcome. Repeating the same decision succeeds without changing it; the opposite decision fails.
- An anonymous InitProducerId ignores the identity fields and timeout; an unsuccessful named InitProducerId returns the default epoch 0 in its error response.
- AddOffsetsToTxn checks group readiness after validating the transaction identity and rejects a group still awaiting SyncGroup with `CONCURRENT_TRANSACTIONS` without enrolling it.
- TxnOffsetCommit checks user partition metadata first. For valid partitions it validates classic group membership before the producer. With a missing group, a nonnegative generation is `UNKNOWN_MEMBER_ID`. Membership uses the same rules as Apache for existing groups. It then verifies an open enrollment by `(group, producer ID, epoch)`, regardless of the supplied transactional ID. The enrollment creates an Empty group if absent and stays open until that group receives its marker, even if the coordinator has acknowledged the decision. Missing, stale, and locally marked enrollments are `INVALID_PRODUCER_EPOCH`; none stages an offset. This mode does not exercise Apache’s legacy post-marker late-offset write.

The producer must not choose explicit AddPartitionsToTxn v4+ on either broker. Apache uses those versions only for broker peer verification; Redpanda advertises v0–3.

Proven by `RedpandaTxnParity.lean::staged_implies_enrolled`, `RedpandaTxnParity.lean::terminal_cannot_stage`.
Checked by `txn.rs::redpanda_explicit_operations_distinguish_stale_and_future_epochs` and companion Redpanda transaction tests.

**D-41** (done) Kafka 2.1 and 2.8 interpret timestamps below `-2` as ordinary ListOffsets timestamps; they do
not yet define or reject the newer sentinels. Both modern Apache ranges check whether the request version
supports a negative timestamp before lookup (D-30). Kafka 3.9 already verifies transactional Produce and
TxnOffsetCommit enrollment; Kafka 2.1 and 2.8 do not. In verification-capable Apache modes, a failed
Produce transaction verification takes precedence over invalid acknowledgments for that partition; the latter
still takes precedence over checksum or record validation during append. Redpanda validates acknowledgments
before transactional append. On Kafka 2.8 a TxnOffsetCommit with an explicit member for an absent group
returns `UNKNOWN_MEMBER_ID`; an ordinary OffsetCommit in a pre-4 Apache era uses `ILLEGAL_GENERATION`
for an absent group with a nonnegative generation. In a classic heartbeat, the old coordinator ignores an
unregistered static instance if the member and generation independently match; a registered mismatched
instance still fences.
Proven by `KafkaVersions.lean::verification_precedes_ack_validation`.
Checked by `list_offsets.rs::legacy_list_offsets_interprets_unknown_negative_times`,
`txn.rs::legacy_transaction_verification_differs_by_era`.

## Object storage

SlateDB’s in-memory caches use a fixed number of shards in readers and writers. Opening a database must not
probe the machine for a shard count; that makes the cache’s partitioning depend on the machine and can even
fail when CPU information cannot be read. Checked by `state.rs::readers_see_committed_state_only`.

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
are not subject to client faults. Iceberg metadata-only updates keep the previous update time; snapshot
commits use the timestamp supplied in the update, not the real clock (D-1).
Checked by `memory.rs::metadata_only_updates_keep_the_previous_timestamp`.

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
`kafstream` crate. Without the feature, they cannot be switched on.
Checked by `sim.rs::dropping_entries_too_early_is_found`.
