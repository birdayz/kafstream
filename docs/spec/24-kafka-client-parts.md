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
an unknown name is an error. The client and the producer take their names from the same settings, in either
order. The client's request timeout and retry backoffs apply to metadata and to batches alike. The request
timeout also sets the minimum delivery timeout together with linger. Where a Java default makes no sense for
us, the rule and the documentation say so.

For a dedicated Admin client, `ClientConfig::from_admin_settings` follows Kafka 4.4.0
`configureDefaultApiTimeoutMs`. An explicit `default.api.timeout.ms` must fit a nonnegative
Java int and be at least `request.timeout.ms`. If omitted, raise the 60 s default to the
request timeout when necessary. Shared `ClientConfig::from_settings` and direct struct
construction do not retain which fields were explicit: `Admin::new` on such a client
still uses the larger timeout. Per-call overrides can be shorter.

`Admin::from_config` creates a dedicated client with Java 4.4.0's default
`bootstrap.resolve.timeout.ms=0`. Await DNS through the configured network before
creating the client, without a retry loop. Keep only resolvable bootstrap entries in
order, retaining their hostnames for connection-time resolution and TLS. If none
resolve, return a configuration error. A malformed address still fails the whole
configuration. Unlike Java the constructor is async so it need not block the caller's
thread. `Admin::new` wraps an existing client and does not change its lazy DNS behavior.
Positive bootstrap resolution budgets are not yet supported.

**K-23** (building) **`Producer::send` is one `async` function that returns when there is room, with a future for the
result.**

```rust
let producer = Producer::new(client, ProducerConfig::default()).await?;
let sent = producer.send(Record::new("orders").key("ann").value("tea")).await?; // waits if the memory is full
let at = sent.await?;                                                           // partition, offset and timestamp
```

Closing or committing stops new records before the sender scans its queues. If a call to `send` saw the old
transaction and has not yet published a new queue, it fails rather than coming in late or entering another
transaction. The new transaction number is set before any record can enter it.
Proven by `ProducerShutdown.lean::a_sealed_scan_cannot_miss_a_publication`.
Checked by `end.rs::a_new_queue_cannot_be_published_after_the_commit_scan`.

**K-24** (building) **A `Consumer` belongs to one task of the application**, so its functions take `&mut self`, and there
is no `wakeup`: whoever stops waiting drops the future, and nothing is lost by that. Heartbeats go on meanwhile.
`max.poll.interval.ms` counts as in Java. Waiting for a position does not consume assignment events or keep
waking the driver while nothing about the position has changed.

When a classic static member exceeds the poll interval, it resets local membership without a
LeaveGroup request. Even if it rejoins in the same generation with the same partitions, it loses
its old position. With manual commits, a partition with a committed offset starts again at that
offset, not after the last record returned before expiry.
Checked by `coordinator.rs::static_poll_expiry_rewinds_without_a_generation_change`.

A dynamic broker-assigned member that exceeds the poll interval sends a leave heartbeat and
rejoins at epoch zero after reporting loss. Even when it gets the same partitions back, it must
fetch their committed offsets again. With no commit and earliest reset, use the broker’s log
start, not the position before loss.
Checked by `modern.rs::poll_expiry_resets_an_uncommitted_partition`.

For committed offsets, use the negotiated OffsetFetch version, not the shape of the reply. In v1 the first
partition error other than `UNKNOWN_TOPIC_OR_PARTITION` or `TOPIC_AUTHORIZATION_FAILED` is the group
error. In v2–7 use the top-level error. A group error supplies no offsets. From v8 look up each requested
group by ID, never by position. Duplicate group IDs make the reply ambiguous; a missing group is an error,
not an empty offset map. This applies to consumers, admin and the client's direct committed-offset calls.
Asking for all topics requires v2; a mandatory stable read requires v7. A consumer requesting particular
partitions can still ask an older broker without the stable flag, as in Java.
Proven by `OffsetLookup.lean::other_groups_cannot_supply_offsets`, `OffsetLookup.lean::duplicate_groups_are_ambiguous`
and `OffsetLookup.lean::v1_preserves_group_error`.
Checked by `groups.rs::offset_fetch_uses_the_requested_group`, `groups.rs::ambiguous_offset_fetch_is_not_empty`,
`groups.rs::offset_fetch_error_level_depends_on_version` and `groups.rs::offset_fetch_request_versions`.

For both consumer protocols, a broker `REQUEST_TIMED_OUT` on OffsetFetch retries at the **same**
coordinator. On OffsetCommit it requires rediscovery. `NOT_COORDINATOR` and `COORDINATOR_NOT_AVAILABLE`
invalidate the coordinator for both, as does losing the connection. For OffsetCommit the only other
ordinary retryable replies are `COORDINATOR_LOAD_IN_PROGRESS` and `UNKNOWN_TOPIC_OR_PARTITION`.
Unexpected reply codes such as `NETWORK_EXCEPTION` fail the commit, even if retryable on other APIs.
A request with multiple failed partitions counts as one attempt. An asynchronous commit is not retried.
Proven by `OffsetLookup.lean::timeout_depends_on_request` and `OffsetLookup.lean::one_attempt_per_reply`.
Checked by `commits.rs::positions_are_asked_for_again`, `modern.rs::questions_for_offsets_and_their_errors`,
`modern.rs::one_failed_commit_even_with_many_partition_errors` and `commits.rs::unexpected_commit_errors_are_final`.

Under KIP-848, submit a synchronous commit before waiting for the last application async commit.
Even an empty sync call or an early sync reply waits. The two waits share one API deadline. Return
only the sync result; an async failure belongs to its own future. Dropping that future does not
remove the wait, nor does timing out the sync call. As in Java 4.4.0, an explicitly empty async
commit replaces the last one with an already completed operation, even with an older reply outstanding.
Empty offsets need no OffsetCommit request. This does not change classic commits or automatic commits.
Proven by `OffsetLookup.lean::sync_waits_for_async`, `OffsetLookup.lean::async_error_is_separate`
and `OffsetLookup.lean::one_commit_deadline`.
Checked by `modern.rs::sync_waits_for_the_last_async_commit`, `modern.rs::empty_async_replaces_the_wait`
and `modern.rs::sync_has_one_deadline`.

Under KIP-848 a `committed` lookup for exactly the partitions of a pending or in-flight position
lookup shares that attempt, even after the caller stopped waiting for the position. Only one application
call can be active. A new call does not attach to an abandoned application request. A terminal reply reaches
both callers. Only a position lookup can install offsets, and only for partitions that have not moved
since it started. Dropping the duplicate must not cancel the original.

Java 4.1.1 chains the duplicate to **one attempt**, not to the result of later retries. In a Java
consumer interrupted while waiting for `position`, a concurrent `committed` lookup saw the same
success or group denial. With `REQUEST_TIMED_OUT` or `COORDINATOR_LOAD_IN_PROGRESS` followed by
success, the position advanced but `committed` expired at its own API timeout. Preserve that observable
outcome, not a second retry stream or an unbounded wait. This does not change classic lookups.
Proven by `OffsetLookup.lean::shared_only_for_same_set` and `OffsetLookup.lean::retry_keeps_one_owner`.
Checked by `modern.rs::shared_offset_attempts`, `modern.rs::sharing_does_not_move_a_position`,
`modern.rs::a_classic_position_lookup_does_not_take_a_committed_call_with_it`,
`modern.rs::an_abandoned_application_lookup_cannot_take_a_new_call_with_it`
and `groups.rs::shared_offset_retry_ends_at_the_callers_deadline`.

Offset and partition lookups report broker authentication failures instead of retrying them. An offset
lookup spanning several leaders returns a terminal error as soon as it sees one, without waiting for
other leaders. Proven by `OffsetLookup.lean::terminal_does_not_wait`.
Checked by `network.rs::beginning_offsets_report_a_login_failure`, `network.rs::end_offsets_report_a_login_failure`,
`network.rs::offsets_for_times_report_a_login_failure`, `network.rs::partitions_for_reports_a_login_failure`
and `network.rs::offsets_report_a_login_failure_without_waiting_for_other_leaders`.

After a seek, a consumer can have a position but no leader. In that case a terminal error while loading
metadata, including a login refusal, reaches the waiting poll. It is not retried silently. Poll reports the
pending error once, without changing the position. A later metadata lookup can succeed. A consumer that
already has all its leaders does not inherit this error from another user of the same client.
Proven by `Poll.lean::report_missing_leader_once`. Checked by `network.rs::a_seek_does_not_hide_a_login_failure`
and `network.rs::a_seek_does_not_hide_a_metadata_failure`.

A position reset is different from a lookup by the application. Each leader answers independently. A consumer
can read a partition as soon as its reset succeeds, even if another partition in that same reply needs a retry
or another leader has not answered. Only failed partitions retry, after the backoff. If no leader is known,
the first attempt starts as soon as metadata names one. An intervening seek wins over a late reply. This
applies to both group protocols. Explicit lookups still wait for all results or fail on a terminal error.
Proven by `OffsetLookup.lean::other_reset_does_not_block`, `OffsetLookup.lean::seek_wins` and
`OffsetLookup.lean::first_attempt_needs_no_backoff`. Checked by `network.rs::a_partial_reset_does_not_hold_back_fetches`,
`network.rs::a_reset_follows_the_leader` and `positions.rs::only_the_missing_position_is_asked_for_again`.

A classic leader finishes computing its assignment before the next heartbeat, including any metadata
refresh it needs. In Java 4.1.1 `onLeaderElected` holds the coordinator monitor through that refresh.
Once `SyncGroup` is sent, heartbeats can run before the answer. Losing membership while still computing
cancels the local assignment and its pending join together. An actual `JoinGroup` or `SyncGroup` request
still has to finish before a new one starts.
Proven by `ConsumerTimers.lean::leader_waits_until_sync` and `ConsumerTimers.lean::reset_only_waits_for_a_reply`.
Checked by `coordinator.rs::a_leader_finishes_assigning_before_its_heartbeat`,
`coordinator.rs::a_reset_during_assignment_does_not_wait_for_an_unsent_sync`,
`coordinator.rs::a_reset_waits_for_the_outstanding_join_or_sync` and
`histories.rs::a_leader_can_rejoin_after_a_delayed_metadata_refresh`.

With `group.protocol=consumer`, an overdue interval commit does not reset its timer while a previous interval
commit is outstanding. After the reply, the next poll can commit the newest consumed positions if the interval is
already overdue. Ordinary broker errors, including retriable ones, do not reset the interval on reply. Rediscovery
of a lost coordinator also respects the minimum retry backoff measured from the latest successful lookup, even
if that coordinator immediately replies `NOT_COORDINATOR`. Failed lookups still back off exponentially. A heartbeat
rejected by the wrong coordinator does not add to the heartbeat retry backoff at the next coordinator.
Proven by `ConsumerTimers.lean::overdue_after_reply` and `ConsumerTimers.lean::no_early_rediscovery`.
Checked by `modern.rs::overdue_auto_commit_waits_only_for_the_reply` and
`modern.rs::interval_commit_failure_does_not_move_the_interval`, and
`modern.rs::rediscovery_waits_after_a_successful_lookup` and `modern.rs::wrong_coordinators_do_not_raise_the_heartbeat_backoff`.

For KIP-848 an ordinary heartbeat waits for both the interval and the reply backoff. Measure the interval
from sending, not from receiving, unless the broker changes it. Then start the new interval on receipt.
Success resets the backoff to attempt zero. Failure cancels the interval and backs off from the reply;
rediscovery after a wrong or unavailable coordinator and rejoining after fencing reset the heartbeat backoff.
Joining (even with an epoch but no assignment yet) and acknowledging bypass both timers, but never send a
second heartbeat while one is outstanding. Leaving is separate.

Java 4.1.1 `AbstractHeartbeatRequestManager` passes `max.poll.interval.ms` as the **jitter factor** to
`HeartbeatRequestState`, not the usual 0.2. For these heartbeats only, multiply the exponential delay by a
seeded draw between one minus and one plus that factor, truncate to milliseconds and cap at the maximum.
Negative waits are already due. If the maximum is no greater than the initial delay the maximum is constant.
With defaults the wait is almost always zero or the maximum, even on success.
`COORDINATOR_LOAD_IN_PROGRESS` retries and `TOPIC_AUTHORIZATION_FAILED` is reported without ending membership.
An unexpected heartbeat **response** error, even `REQUEST_TIMED_OUT`, ends membership. A lost reply can retry.
Proven by `ConsumerTimers.lean::heartbeat_after_reply`, `ConsumerTimers.lean::heartbeat_after_failure` and
`ConsumerTimers.lean::urgent_waits_only_for_flight`. Checked by `modern.rs::the_broker_says_how_often`,
`modern.rs::a_slow_reply_does_not_restart_the_interval`, `modern.rs::joining_does_not_wait_for_backoff`,
`modern.rs::some_errors_end_the_membership`, `modern.rs::the_consumer_uses_poll_interval_jitter`,
`modern.rs::a_failed_heartbeat_uses_poll_interval_jitter` and
`backoff.rs::heartbeat_jitter_uses_the_poll_interval`.

KIP-1092 with broker assignment uses the ordinary incremental heartbeat fields on leave. Clear the
assignment, and on close or unsubscribe clear the subscription too. After an acknowledged assignment
this means sending empty lists rather than omitting the fields. Poll expiry retains the subscription.
A static member uses epoch −2 unless explicitly leaving (−1). A dynamic member uses −1 **even for
`REMAIN_IN_GROUP`** (`LeaveGroup::Never`). In Java 4.1.1 that option disables the immediate leave
path but not the urgent heartbeat for state `LEAVING`. With a known coordinator and no pending
heartbeat, the broker removes the member. With a heartbeat outstanding, wait for its reply within
the close budget; if the budget runs out first, do not send a second heartbeat. Other leave modes
can send immediately. Once commits drain, leave takes precedence over a due heartbeat. Even
while joining, leave does not repeat join-only fields. Unsubscribing a remote pattern sends an
empty regex. This does not change classic membership.
Proven by `ConsumerTimers.lean::remain_waits_for_flight` and `ConsumerTimers.lean::static_leave_epoch`.
Checked by `modern.rs::saying_goodbye`, `modern.rs::dynamic_remain_observes_the_close_budget`,
`modern.rs::close_precedes_a_due_heartbeat`, `modern.rs::leaving_during_join`,
`modern.rs::the_broker_matches_a_pattern` and `modern.rs::poll_expiry_keeps_the_subscription`.

A new consumer reads the shared metadata snapshot for its initial subscription, even if it
subscribes before its driver starts. A cached topic ID needs no separate name lookup for a
broker assignment. A different ID for the same name still requires resolution.
Proven by `ConsumerGroup.lean::initial_snapshot_resolves_cached_grants`.
Checked by `assignment.rs::a_warm_subscription_precedes_the_driver` and
`histories.rs::a_returning_member_uses_the_cached_topic_id`.

In a Java 4.4.0 membership-manager control with scripted heartbeat replies, an empty assignment
at epoch 2 followed by a grant of partition 2 at the same epoch produced an explicit empty
acknowledgement while the ID was unknown. After metadata resolution and application processing,
the member acknowledged partition 2 at epoch 2. A warm cache skipped the partial acknowledgement;
without a grant, metadata alone did not assign anything. This tests the client, not broker timing.

With broker assignment, as in Java 4.1.1, the consumer can acknowledge a partial assignment and resolve
more of the same target before that heartbeat returns. After a disconnect it repeats its full state once,
then returns to incremental heartbeats. A reply with no assignment does not change the target.
The member epoch for commits can advance while an assignment callback is queued. `assignment_epoch()`
identifies the heartbeat that supplied the callback's target, not the current epoch for commits. The history
checks ownership at the grant epoch, not at delivery. An earlier grant cannot turn into a second grant in a
later epoch because a metadata lookup or the application took time.
Proven by `ConsumerGroup.lean::heartbeat_keeps_origin`. Checked by
`modern.rs::a_partial_assignment_can_resolve_before_the_reply`,
`modern.rs::a_disconnected_heartbeat_gets_one_full_retry` and
`histories.rs::a_partial_assignment_keeps_its_grant_epoch`.

`max.poll.records` limits one poll, not a fetch request. It counts records across all partitions, even when the
limit falls inside a compressed batch. After a seek, earlier records in that batch do not count. A poll can
return fewer than the limit. The consumer keeps the rest in order. A pause keeps it; a seek or loss of the
partition discards it. The position used for commits never passes a record that still has to be returned.
If a fetch contains valid records followed by a corrupt record or batch, the poll returns the valid prefix.
Later polls report the error at the first unread offset until the application seeks or loses the partition.
A seek can skip an earlier uncompressed legacy record with a bad checksum, but not a broken length field:
the reader still needs to know where the next record begins. A v2 checksum protects the whole batch.
The simulated application retries transient wire corruption by seeking to the same offset, never past it.
Proven by `Poll.lean::blocked_until_seek`. Checked by `network.rs::a_corrupt_record_blocks_until_a_seek`.
If the broker denies a fetch, the poll reports the name of the denied topic and keeps the broker error code.
It does not advance that partition. Once access is restored, the same consumer can read from that position.

A partition awaiting the assignment callback, pending revocation, or waiting for an offset reset does not
supply records or start new fetches. A fetch already in flight cannot advance its consumed position. Other
partitions on that broker keep fetching. With a reset policy, an out-of-range fetch requests a reset without
returning a record or committing a position for that partition.
Proven by `Poll.lean::pending_cannot_advance`. Checked by `poll.rs::pending_partitions_do_not_supply_records` and
`poll.rs::a_buffered_but_unfetchable_partition_does_not_block_others`.

The fetcher can read ahead while the application works. Unlike Java's `AbstractFetch`, it can ask for more
when a partition still has a chunk queued, up to `FetchConfig::buffered` (two by default). This does not move
the consumer's position.

```rust
let mut consumer = Consumer::new(client, ConsumerConfig::group("billing"))?;
consumer.subscribe(["orders"]);
loop {
    let records = consumer.poll().await?;      // records of one or more partitions
    for r in records.iter() { bill(r?)?; }
    consumer.commit().await?;
}
```

**K-25** (building) **The newest protocol that both sides know.** The client uses Kafka 4 transactions
(KIP-890) when the broker has enabled them, supports broker-assigned groups (KIP-848) on request and
uses topic IDs and fetch sessions. Older brokers use earlier versions. Checking all fallbacks down to
Kafka 2.1 is still open. A static classic member must not silently lose its instance ID. It needs
JoinGroup v5, SyncGroup v3, Heartbeat v3 and OffsetCommit v7 or later. Reject an earlier version
before sending the request.
Checked by `driver.rs::static_members_need_versions_that_carry_the_instance_id`,
`transactions_v2.rs::transactions_v2_fence_the_previous_epoch`,
`consumer_groups.rs::consumer_groups_revoke_before_new_ownership`, `consumer.rs::the_broker_assigns_both_partitions`,
`consumer.rs::an_old_broker_and_the_new_protocol` and `conformance.rs::fetch_sessions_keep_requests`.

For Kafka 4.4.0, operation codes are 0–15, permission codes 0–3 and resource type codes
0–7. Decode zero and every unassigned signed byte as Unknown, never as the Any wildcard.
Checked by `acls.rs::operation_codes`, `acls.rs::permission_codes` and `acls.rs::resource_codes`.

CreateAcls and DeleteAcls require v1 or later even for literal patterns. Kafka 4.4.0
rejects v0 at the API boundary, not just for prefixed patterns. Report UnsupportedVersion
without sending a mutation to a v0-only broker.
Checked by `others.rs::acl_mutations_reject_v0`.

Admin `force_terminate_transaction` fences a single transactional ID on its
transaction coordinator via InitProducerId with producer ID and epoch -1. Send the
explicit call timeout as transaction timeout, or the request timeout if omitted.
Discard the returned identity on success and propagate transactional ID authorization
failure. Checked by `others.rs::terminate_fences_one_transactional_id`.

Admin DescribeConfigs returns exactly the requested (resource type, name) keys.
For topics (2), client metrics subscriptions (16) and groups (32), an empty list of
entries is a success, not a missing result. Ignore unsolicited resources. A missing
requested result fails only that key (Rust UnknownServerError for Java's ApiException).
Checked by `others.rs::empty_topic_configs_are_not_missing_results` and
`others.rs::each_subscription_and_group_has_its_own_empty_config`.

DescribeConfigs sends each named broker (4) and broker logger (8) to that broker.
Batch the two kinds for the same broker in one request, but keep both result keys
even though their names coincide. Checked by `others.rs::describe_configs_groups_by_broker_not_kind`.

IncrementalAlterConfigs batches the default broker (empty name), topics, client metrics
and groups together on a broker connection. Preserve SET (0) and APPEND (2) and the
value for each change. Match error codes and messages by resource, not reply order;
a later successful call has its own results. Checked by
`others.rs::incremental_config_errors_belong_to_their_resources`.

DescribeClientQuotas filter components compare by entity type and match: named,
default and any are distinct. Send the filter to the broker; do not filter the
response again locally. Keep all components of each returned entity as its key,
even when several users share a client ID. Checked by
`others.rs::quota_filter_components_distinguish_default_from_any` and
`others.rs::quota_results_keep_the_complete_entity`.

AlterClientQuotas passes even an empty entity type to the broker. Keep its error
separate from that of a user with the same name. Unlike Java's unmodifiable map
of futures, Rust returns an owned snapshot: callers can edit their own copy but
cannot change the client's results for other callers. Checked for error routing by
`others.rs::quota_alteration_errors_distinguish_entity_types`.

DescribeUserScramCredentials v0 sends an empty compact array for all users
(omitted or empty selection), not null. Both select all users, but Kafka 4.4.0's
request builder serializes the former as `01 00`. Preserve explicit names in order;
Rust strings cannot represent the null elements Java skips. Keep each user's
ordered mechanism and iteration pairs. Checked by
`rest.rs::the_mechanisms_of_users_are_described`.

Admin AlterUserScramCredentials rejects unknown mechanisms on deletions and
upsertions locally. Return UnsupportedSaslMechanism for those users without sending
their changes. Other users in the same call retain their own results. Rust exposes
per-user results rather than Java's additional aggregate future. Checked by
`others.rs::unknown_scram_mechanisms_do_not_reach_the_controller`.

When a user deletes one SCRAM mechanism and adds another, send both changes
alongside other users' changes but return only one result per user. Checked by
`others.rs::scram_changes_share_a_result_by_user`.

Admin DescribeAcls with a literal principal filter preserves the permissions of
all matching bindings. An empty successful response returns an empty list;
SecurityDisabled is an error. Checked by `others.rs::acls_by_principal`.

Admin CreateAcls matches replies by position in the sent batch. A SecurityDisabled
error applies only to its binding. Rust returns individual outcomes instead of an
additional aggregate future. Checked by `others.rs::creation_errors_follow_the_sent_bindings`.

DeleteAcls retains SecurityDisabled at the level where it occurred. A failed
filter is not a successful filter with a failed match. Preserve successful matches
in reply order, including an empty list. Rust exposes the nested results rather
than an aggregate future and returns just the error for a failed match, not its
binding. Checked by `others.rs::deletion_errors_stay_at_their_own_level`.

At v1, Admin ACL requests preserve literal and prefixed bindings and the Any pattern in
filters. Compare the decoded requests with Java 4.4.0 serialized bodies in Rust's sorted
key order. Unknown resource types are rejected locally for creation (per binding) and
description (whole request), with InvalidRequest instead of Java's builder exception.
Checked by `others.rs::acl_request_bodies_v1` and `others.rs::unknown_acl_resource_type`.

On v1 ACL replies, flatten each described resource into its bindings. Preserve each deletion
filter's own matching list, including a binding repeated in another filter's list. Compare
with serialized Kafka 4.4.0 responses in `others.rs::described_bindings_v1` and
`others.rs::deleted_bindings_v1`.

Admin `delete_acls` rejects the entire filter set locally if any resource type, pattern type,
operation or permission is Unknown. Never send the remaining filters separately: that could
perform a deletion Java's DeleteAcls builder rejects. Any is a wildcard, not Unknown. Rust
reports InvalidRequest for each distinct filter in place of Java 4.4.0's builder exception.
Checked by `others.rs::unknown_element_prevents_all_deletions`.

For every Admin call, when a broker connection attempt fails because the address is unknown,
request metadata through the normal refresh backoff. Repeat on each such attempt, as Java
4.4.0's ConstantNodeIdProvider does for fixed targets. This applies both to explicit broker
routes and to leaders and coordinators already resolved to broker IDs. A fixed broker
stays mapped. As in Java's AdminApiDriver, send affected leader and coordinator keys
back to lookup on a missing address, dropping stale Admin leader entries. Lookup may
start immediately; fulfillment still observes retry backoff and the original deadline.
A broker response with the same error code is not an address failure.
Proven by `KafkaVersions.lean::departed_broker_routes` for route selection.
Checked by `others.rs::log_dirs_on_new_broker`, `others.rs::feature_target_new_broker`,
`offsets.rs::departed_cached_leader` and `groups.rs::departed_group_coordinator`.

Admin `alter_replica_log_dirs` groups requested moves by broker, path and topic. Apply
partition results only to the responding broker's requested replicas. Ignore extra results;
for an omitted replica report the local missing-result error (`UnknownServerError` in
Rust, a generic ApiException in Java). A broker timeout leaves other results intact.
Checked by `others.rs::directory_moves_by_broker`, `others.rs::directory_move_partitions`
and `others.rs::directory_move_grouping`.

Admin directory results are independent per broker. A silent broker timing out does not
remove another broker's directories. `describe_log_dirs` retains an offline directory
with its storage error; `describe_replica_log_dirs` skips it. Within each responding
broker, match by topic and partition. Current and future paths have independent lags;
a missing copy has no path and lag −1. Ignore unrequested partitions.
Checked by `others.rs::directory_broker_results`, `others.rs::replica_directory_results`
and `others.rs::missing_replica_directory`.

Admin `describe_log_dirs` follows Java 4.4.0 LogDirDescription for both volume sizes.
Before v4 the counts are absent. From v4 decode each independently: only −1 means
unknown. Preserve other signed values verbatim, not as validated storage capacities.
Proven by `KafkaVersions.lean::volume_bytes_present`.
Checked by `others.rs::log_directory_volume_sizes`.

Admin `describe_log_dirs` and `describe_replica_log_dirs` select the newest common
DescribeLogDirs version in 1–5. As in Java 4.4.0, `LogDir.is_cordoned` reports the
per-directory v5 flag and defaults to false on older versions. Cordoning does not hide
replicas or change their current and future paths. Adding the public field requires Rust
callers constructing `LogDir` literals to supply it.
Proven by `KafkaVersions.lean::cordon_visible` for negotiated flag visibility.
Checked by `others.rs::log_directory_cordon_status`.

On broker connections, Admin `unregister_controller(id)` sends UnregisterController v0
through any broker with the original controller ID on each attempt. Without v0 it fails
locally. As in Java 4.4.0, only REQUEST_TIMED_OUT among response codes permits a retry;
success and all other responses are final, including NOT_CONTROLLER. The ordinary Admin
deadline bounds retries and silence. This removes a registration, not a quorum voter.

For both UnregisterBroker and UnregisterController, `Admin::with_unregister_retries(n)`
allows the initial attempt and n retries per call. Only REQUEST_TIMED_OUT among
response codes is retried. As in Java 4.4.0, exhaustion gives a timeout retaining
its cause. Count attempts at dispatch as for the partition budget below. Use the
same give-up rule at either budget or deadline: prefer a deferred final error,
then a timeout carrying the last recorded failure, then a plain timeout if the
driver has no cause. Without this option unregistration remains deadline-only.
A success or final error on the last allowed attempt still decides the call.
Proven by `KafkaVersions.lean::unregister_first_final`, `KafkaVersions.lean::unregister_bounded_final` and `KafkaVersions.lean::unregister_retry_limit`.
Checked by `others.rs::unregister_last_attempt`.
Checked by `others.rs::unregister_retry_limits`.
Checked by `others.rs::unregister_controller_responses` and `others.rs::unregister_controller_limits`.

Admin `describe_features_on(broker)` corresponds to Java 4.4.0's DescribeFeaturesOptions.nodeId
on broker connections. Use the fixed broker route
for every explicit request, including retries, within the ordinary Admin deadline. Other brokers
may supply metadata or answer connection probes, never supply the selected broker's features.
This selects the destination, not the v5 node check. Controller-only bootstrap is not implied.
Proven by `KafkaVersions.lean::feature_target_stays_fixed`.
Checked by `others.rs::features_from_selected_broker`, `others.rs::feature_target_cold_start`,
`others.rs::feature_target_survives_disconnect` and `others.rs::feature_target_new_broker`.

ElectLeaders sends preferred (0) or unclean (1) elections to the controller,
grouping selected partitions by topic. Partition errors, including cluster
authorization failures, are individual outcomes. A top-level failure or silence
through the call deadline fails the call instead of returning a partition map.
Checked by `topics.rs::election_partition_results_and_timeout` and `topics.rs::leaders_are_elected`.

ListPartitionReassignments sends null topics for the unfiltered call or the selected
partitions grouped by topic. After NOT_CONTROLLER refresh the controller and retry;
UNKNOWN_TOPIC_OR_PARTITION is a final call error. Return the ordered full, adding
and removing replica lists for each partition without sorting them. A filtered call
returns only the ongoing reassignments reported, not placeholders for idle partitions.
Checked by `topics.rs::list_reassignments_after_controller_move`, `topics.rs::reassignment_replica_order`
and `topics.rs::reassignments_are_listed`.

AlterPartitionReassignments counts the partition entries across all returned topics,
including extra entries, against the distinct valid keys sent. If the top level and
every partition report success but the counts differ, fail every sent key with
UnknownServerError, including keys present in the reply. Keep locally invalid keys
separate. Retry NOT_CONTROLLER on the refreshed controller. Preserve explicit errors
rather than masking them with a count failure: a top-level failure applies to all
sent keys, otherwise retain per-key errors and successes. Rust still resolves missing
keys locally even in malformed mixed replies where Java can leave futures pending,
and keeps an explicit top-level error on an empty reply where Java's count check
would lose it. Count validation does not replace key matching.
Proven by `KafkaVersions.lean::reassignment_success_count`.
Checked by `topics.rs::reassignment_reply_counts` and `topics.rs::reassignment_controller_results`.

CreateTopics, DeleteTopics and DescribeTopics reject empty names locally. If no valid
names remain, send neither the operation nor a discovery request. Rust string inputs
exclude Java's null case. The shared Admin empty-name check returns InvalidTopicException
with message `The given topic name '' cannot be represented in a request.`, including
when called by the local partition validator. This keeps Rust's stronger local checks
where Java would defer validation to the broker.
Checked by `topics.rs::a_topic_without_a_name_is_not_sent`.

For DescribeTopics by ID, missing or nameless metadata yields UnknownTopicId with
message `TopicId <id> not found.`. DescribeTopics and DeleteTopics reject the zero
ID locally as InvalidTopicException with message `The given topic id '<id>' cannot be represented in a request.`
(uppercase `ID` for DeleteTopics). Use Kafka's unpadded URL-safe Base64 of the 16
network-order UUID bytes for these IDs. These are the error message fields, not
the enclosing Rust error display or Java future exception wrapper.
Checked by `topics.rs::topic_id_diagnostics` and `topics.rs::topics_are_described_by_their_ids`.

For DescribeTopics by name, apply the options timeout to the initial DescribeCluster
call. If that times out, fail the valid names without sending a partition request.
As in Kafka 4.4.0, once nodes are available the DescribeTopicPartitions call gets
its own options timeout. A longer request timeout cannot extend either deadline.
Checked by `topics.rs::describe_topics_silence`.

For DescribeTopics by name using DescribeTopicPartitions, request outstanding names in
sorted order. On contiguous pages retain the partial topic, resuming at its collected
partition count. Append subsequent partitions and drop completed topics from the next
request. A topic authorization error does not discard successful siblings. Expose topic
operations only when requested, even if the broker supplied them unconditionally.
Checked by `topics.rs::first_topic_spans_pages`,
`topics.rs::a_description_that_needs_several_responses_is_put_together`,
`topics.rs::topic_operations_are_optional` and
`topics.rs::a_topic_can_fail_alone_and_say_who_may_do_what`.

Admin CreateTopics sends explicit replica assignments to the controller with partition
count and replication factor set to −1. On NOT_CONTROLLER refresh the controller and
resend the assignments. After a disconnect observe retry backoff before resending.
Checked by `rest.rs::a_second_attempt_waits_for_the_retry_backoff`.
Match results by name; an omitted topic gets the local
missing-result error (UnknownServerError) without losing successful siblings.
With quota retries enabled, retry only throttled topics after the requested delay,
retaining successes and final errors across repeated throttling.
Checked by `topics.rs::topics_are_created_by_the_controller`, `topics.rs::a_new_controller_is_found`,
`topics.rs::a_topic_that_the_response_leaves_out_fails` and
`topics.rs::only_the_topics_that_wait_for_a_quota_are_sent_again`.

DeleteTopics matches the requested key kind throughout a call. A name request needs
no IDs in the response; an ID request needs no names. Return deletion-disabled and
unknown-name or unknown-ID errors without retrying. An omitted key fails locally
with UnknownServerError. Preserve these results and successes while retrying only
quota failures, using the original key kind.
Checked by `topics.rs::delete_topic_results` and `topics.rs::delete_topic_quota_retries`.

CreatePartitions sends the requested total count per topic, with either null assignments
or an ordered list of replicas for each added partition. Match results by name and
retain the broker's error detail. Quota retries preserve the requested total and
exclude topics that have already succeeded or failed permanently.
Checked by `topics.rs::partition_assignments_and_errors` and `topics.rs::partition_quota_retries`.

For CreateTopics, DeleteTopics by name or ID and CreatePartitions, return
`Error::ThrottlingQuotaExceeded` with the broker message and throttle time in ms.
With quota retries disabled report the signed wire value unchanged. If the call
expires during retries, keep the latest quota error per pending topic and subtract
whole milliseconds since that reply was processed, not since the first attempt.
As in Kafka 4.4.0's maybeCompleteQuotaExceededException, narrow elapsed time and
subtract with signed 32-bit wraparound, then clamp the result to zero from below.
Proven by `KafkaVersions.lean::quota_time_remaining` for a representable difference.
Checked by `topics.rs::a_quota_can_be_an_error_right_away`,
`topics.rs::a_quota_that_never_has_room_is_the_error_at_the_end`,
`topics.rs::quota_time_from_latest_reply`, `topics.rs::quota_time_by_id`,
`topics.rs::deleting_waits_for_quotas_as_creating_does`, `topics.rs::delete_topic_quota_retries`,
`topics.rs::partition_quota_retries` and `topics.rs::partitions_are_added_and_quotas_are_waited_for`.

Admin `describe_features` uses the newest common ApiVersions version from v0 through v5,
independently of the initial connection probe. A successful response before v3 has no feature
maps or finalized epoch. From v3 send the client software name and version. As in Java 4.4.0's
explicit Admin request, leave the v5 cluster and node checks unset (null and -1).
Proven by `KafkaVersions.lean::admin_feature_versions`.
Checked by `others.rs::admin_feature_versions` and
`others.rs::features_are_what_a_broker_says_when_asked_for_its_versions`.

For the following client and admin APIs where Java 4.4.0 uses the default `AbstractResponse.shouldClientThrottle`, apply a positive
leading `throttle_time_ms` after the negotiated response header. This includes OffsetForLeaderEpoch
from v2, consumer, share and streams group heartbeats and descriptions, share fetch and
acknowledgement, share group offset administration, streams topology description updates,
telemetry subscriptions and pushes, client
quotas, feature updates, cluster, producer and transaction descriptions, transaction and config
resource listings, controller unregistration, and adding, updating or removing Raft voters.
This covers direct `Conn` calls
even without a high-level client API. Broker-internal replication is outside this rule. Use
the existing connection throttle even if the caller drops the reply. Do not lower version thresholds
for older APIs that override this default.
Checked by `conn.rs::modern_response_throttles` and `network.rs::a_throttle_counts_without_a_reader`.

For Produce from v6, the throttle follows the partition results. The delay starts when the
connection receives the response, even if nobody reads the reply. A late reader does not
restart it. Older versions do not impose an additional client delay.
Checked by `network.rs::produce_throttles_before_the_caller_reads` and
`network.rs::a_throttled_connection_holds_requests_back`.

Create, describe, renew and expire delegation token responses from v1 place the throttle
after the result fields and before any tagged fields. Decode it on arrival, not when the
caller reads the reply. A dropped reply still delays the next request on this connection.
Checked by `network.rs::delegation_token_throttles_follow_the_result`.

For OffsetDelete v0 the response body starts with a two-byte error code, then a four-byte
signed throttle duration in milliseconds. Apply a positive duration to the connection even
on an error or if the caller dropped its reply. Zero and negative durations do not delay
the next request. The error code is not part of the duration.
Checked by `network.rs::offset_delete_throttle_follows_the_error_code`.

For idempotent and transactional initialization and epoch renewal, BatchProducer negotiates
InitProducerId up to v5, the last stable version in Kafka 4.4.0. This limit is independent of
transaction.version. Do not opt into the unstable two-phase commit protocol (v6).
Proven by `KafkaVersions.lean::init_producer_newest_stable`.
Checked by `batch_init.rs::batch_init_uses_the_newest_stable_version`.

`Admin::with_partition_retries(n)` applies Kafka 4.4.0's AdminApiDriver request
budget to ListOffsets and DeleteRecords. Within one call allow one initial attempt
and n retries independently for the leader lookup and each destination broker.
Count dispatches before connection or version negotiation, not individual keys.
Revisiting a scope does not reset its count. At exhaustion time out only that
scope's pending keys before another dispatch; retain successes and the original
call deadline. As at deadline, retain the last recorded request failure as
`GaveUp(cause)` (timeout, not a disconnect), exposing its broker code if any.
A retriable partition reply alone records no request failure; without a recorded
cause report a plain timeout. Without an explicit limit Rust keeps its deadline-only behavior
(Java defaults to 2³¹−1 retries). This is not a general Admin configuration parser
or a retry limit for other operations. Connection-level retries internal to a
Java Call need not correspond one-to-one to Rust dispatches.
Proven by `KafkaVersions.lean::partition_retry_budget`.
Checked by `offsets.rs::partition_retry_limit`, `offsets.rs::missing_leader_exhausts_lookup`
and `topics.rs::delete_retry_scopes`.

For Admin ListOffsets partition replies only LEADER_NOT_AVAILABLE (5) and
NOT_LEADER_OR_FOLLOWER (6) invalidate the leader mapping. Retry other retriable
partition errors on the same broker, even for UNKNOWN_TOPIC_OR_PARTITION. This
is narrower than DeleteRecords, which remaps on invalid metadata generally.
Proven for ListOffsets by `KafkaVersions.lean::listed_retry_keeps_broker`.
Checked by `offsets.rs::only_leader_errors_remap_list_offsets` and
`topics.rs::delete_records_remaps_unknown_partitions`.

For DeleteRecords, a SASL refusal when reconnecting to one partition leader is a
terminal login failure for its keys only. Do not send a deletion to that leader.
Keep low watermarks from successful leaders. Rust surfaces the broker refusal as
`Error::Login` rather than Java’s SaslAuthenticationException.
Checked by `topics.rs::delete_records_login_failure`.

For successful Admin ListOffsets results, preserve the signed offset and timestamp.
As in Kafka 4.4.0 ListOffsetsHandler, the leader epoch is absent before v4 and when
it equals −1. Report every other epoch verbatim, not as a validated epoch for routing.
This does not change validation in consumer position management or direct Client calls.
Proven by `KafkaVersions.lean::listed_offset_fields`.
Checked by `offsets.rs::listed_offset_epochs` and `offsets.rs::listed_offsets_by_topic`.

ListOffsets negotiates up to v11 (Kafka 4.4.0) for Admin, consumers and direct client calls.
The minimum is v1, v2 for `read_committed`, and at least the highest minimum of the requested
timestamps at that leader: v7 for maximum timestamp (-3), v8 for earliest local (-4), v9 for latest
tiered (-5), v11 for earliest pending upload (-6). Never send a special timestamp on an older
version. With tiered storage disabled, Admin preserves the broker's successful unknown offset (-1).
Proven by `KafkaVersions.lean::list_offsets_fits`.
Checked by `offsets.rs::tiered_storage_needs_a_broker_that_knows_it`,
`offsets.rs::list_offsets_negotiates_the_latest_common_version`, `offsets.rs::isolation_needs_version_two`,
`offsets.rs::special_timestamps_need_support_on_direct_calls` and `offsets.rs::pending_upload_without_tiered_storage`.

`send::Producer::send_offsets` shares `max.block.ms` between looking up missing topic metadata
and waiting for the offset commit. An empty set needs neither. Closing the producer wakes callers
waiting for offset topic metadata with a closed error, without submitting offsets. A producer clone that waits for
metadata must not send its offsets in a subsequent transaction. Use the shared client cache for warm
topics. After a metadata response, a missing ID is a reason to use names, not to wait for another response.

A record producer’s TxnOffsetCommit can use v0–2 only with the default group metadata:
generation -1, empty member ID and no group instance ID. Any other generation, including -2,
requires v3 or later, just as in Kafka 4.4.0. Reject an incompatible version before sending
TxnOffsetCommit. This check is separate from application input validation and any earlier
V1 AddOffsetsToTxn. From v3, preserve the supplied membership fields.
Proven by `KafkaVersions.lean::legacy_offsets_require_unknown_member`.
Checked by `txn_offsets.rs::group_metadata_needs_version_three`.

For transaction V2, use TxnOffsetCommit v6 when the group coordinator supports it and every topic
has a distinct nonzero ID. Otherwise use v5 with names for the entire request. In a direct Java
4.4.0 `MetadataSnapshot` control, two names with the same ID throw `IllegalStateException`
while building the reverse map, before an offset request can be built. Rust keeps both names
and uses v5 for these offsets rather than resolving replies through an ambiguous ID.
Checked for both producers by `txn_offsets.rs::multi_topic_offsets_require_distinct_ids`.
Keep the existing v5 floor for V2:
unlike Java's request builder we do not fall back to a version that needs a separate AddOffsetsToTxn.
V1 uses names through v4. Keep the topic mapping of the original request on retries. Resolve v6 replies
only against that mapping, not current metadata. An unknown ID cannot acknowledge a partition.
`UNKNOWN_TOPIC_ID` retries; `GROUP_ID_NOT_FOUND` and `STALE_MEMBER_EPOCH` require an abort like
`ILLEGAL_GENERATION`. As a recovery safeguard beyond Java, explicit abort drops queued V2 offset
commits, including retries, so a deleted topic cannot keep EndTxn behind its old ID. Process any
in-flight reply first, including fatal errors. This rule concerns the general producer, not `BatchProducer`.

Both producers require Produce v7 or later for Zstd on every connection, including retries and
requests without acknowledgments. Kafka 4.4.0’s builder rejects v3–6 with
`UnsupportedCompressionTypeException`. Rust reports the local version mismatch as
`UnsupportedVersion` rather than a broker error. Do not send the request or change the codec.
Other codecs retain the v3 minimum unless the transaction protocol requires a newer version.
Checked by `batch_produce.rs::zstd_requires_produce_v7`.

The low-level Produce body encoder covers v3–13, independent of the producer’s selection policy.
Compare the full uncompressed request bodies, including record batches, with Java 4.4.0 for the
current-format builder cases with and without a topic ID and the default builder with a keyed
record. The name-only control deliberately encodes a zero ID at v13; it tests the builder, not
which version to send to a broker.
Checked by `produce_body.rs::java_produce_builders`.

For the record producer too, V2 transactions require Produce v12 or later on every connection.
Java 4.4.0's builder allows older versions, but those cannot add the partition implicitly and
V2 sends no separate AddPartitionsToTxn. Fail delivery with UnsupportedVersion before writing
on an incompatible connection, even on retry. This does not undo a previous attempt.
The V2 lower bound follows from `KafkaVersions.lean::batch_produce_preserves_mode`.
Checked by `batch_produce.rs::record_v2_requires_implicit_enrollment`.

For record Produce v13, require a distinct nonzero ID per topic in the request, just as for
batch Produce. Several partitions of one topic may share its ID. On a collision, cap the
whole request at v12 and match replies by name: a reverse map keyed by ID would lose a topic.
This uses the same safeguard as transactional offset commits rather than Java's rejection of
ambiguous metadata. The v13 condition is in `KafkaVersions.lean::batch_produce_preserves_mode`.
Checked by `batch_produce.rs::record_produce_needs_distinct_ids`.

`BatchProducer` negotiates Produce on each send, including retries. V1 transactions use v3–11
because they enlist partitions separately. Idempotent writes outside a transaction use v3–13.
V2 uses v12–13: unlike Java’s builder, reject a downgrade that cannot enlist the partition.
Use the highest common version, limiting it to v12 if any topic in that request lacks a nonzero
ID or shares its ID with another requested topic. Java 4.4.0 can send a zero ID; Rust uses names
instead of relying on `UNKNOWN_TOPIC_ID` for that case. Match v13 replies by the IDs captured
for that send and partition index, never by position or subsequent metadata. A missing match
cannot acknowledge a batch. Retry with refreshed routing and the original record bytes.
Proven by `KafkaVersions.lean::batch_produce_preserves_mode`.
Checked by `batch_produce.rs::batch_produce_versions`, `batch_produce.rs::batch_produce_matches_ids_on_retry`.

Both producers negotiate EndTxn on each coordinator connection for commits and aborts. For V1 use
its highest common version through v4 (`TRANSACTION_ABORTABLE`), as in Kafka 4.4.0. For V2 require
v5: unlike Java’s builder, never downgrade to a reply without the next producer ID and epoch.
If the required range is unavailable, fail before sending on that connection and retain the current
identity. This does not resolve a lost decision on a previous connection.
Proven by `KafkaVersions.lean::end_txn_preserves_mode`.
At the raw wire level, a commit preserves the transaction ID, producer ID and epoch in v0–5.
A NOT_COORDINATOR reply carries one error and its throttle time even at v0, but the client
only applies that throttle from v1. The error reply in v5 has no successor identity (-1, -1).
Checked by `batch_end.rs::end_txn_preserves_mode_on_each_connection`,
`txn_offsets.rs::end_txn_uses_the_transaction_protocol` and `network.rs::end_txn_commit_error`.

`BatchProducer` also requires TxnOffsetCommit v5 or later for V2: the group is added by that
request alone. Check this on each coordinator connection, including after a retry. Reject a
coordinator that only supports earlier versions without sending offsets or committing. For V2, use the same v6 selection rule as the general producer. Look up uncached input topics
once before submission using the batch client’s normal metadata retry policy. Keep both names
and IDs from that snapshot across retries, encoding only the negotiated format. A v6 success
must cover every requested (ID, partition) pair. Retry an incomplete acknowledgement within
the normal coordinator retry budget. Unlike the general producer, the batch API has exclusive
access to the transaction and no shared `max.block.ms` setting.
V1 adds the group separately and uses the highest common version
through v4 with topic names, as in both V1 builders in Java 4.4.0. Version 4 allows the broker
to report `TRANSACTION_ABORTABLE`. Return that error to the caller without sending a commit.
Proven by `KafkaVersions.lean::batch_offsets_enroll_group`.
Checked by `batch_offsets.rs::batch_offsets_require_group_enrollment`,
`batch_offsets.rs::batch_offset_topic_ids` and `offsets.rs::transactional_offsets_on_apache_kafka`.
Version ceiling, admission and abort queue rules proven by `KafkaVersions.lean::ids_for_every_topic`,
`KafkaVersions.lean::offsets_stay_in_transaction` and `KafkaVersions.lean::abort_skips_offset_retries`.
Checked by `txn_offsets.rs::transaction_offsets_use_one_format`, `txn_offsets.rs::retry_uses_the_original_ids`,
`txn_offsets.rs::metadata_cannot_cross_transactions`, `txn_offsets.rs::metadata_and_commit_share_one_deadline`,
`txn_offsets.rs::close_interrupts_offset_lookup`, `txn_offsets.rs::metadata_lookup_expires`, `offsets.rs::abort_stops_offset_retries`,
`offsets.rs::transactional_offsets_on_apache_kafka` and `offsets.rs::an_error_of_an_offset_is_abortable_or_fatal`.

**K-26** (building) **Random histories are checked, not only examples.** A seed makes up a cluster, a workload of
producers, consumers and admin calls, and faults at any point. The seed selects V1 or V2 for the whole cluster
and classic or broker assignment for each subscribed consumer group. Heartbeat faults include the broker-assigned
protocol. On Kafka 4.1 a subscribed member must get its assignment, read records and commit its positions. A broker
that lacks the protocol must yield `UnsupportedVersion`, not a silent wait.
For one seed, `--history` prints the original
history even on failure. `--keep` skips the search for a smaller plan, not the history. Whatever happens,
all of these hold:

1. What was acknowledged is there, once with an idempotent producer. For a producer that guarantees order,
   the first appearances in each partition are in the order of the calls, and acknowledged offsets, when
   reported, increase in that order. A non-idempotent producer can write a whole batch again after losing
   its answer; its extra copies do not count as new first appearances.
2. What was not acknowledged is there at most once, and the caller has got an error.
3. A committed transaction is seen as a whole, and an aborted one by nobody with `read_committed`.
4. A group processes each record at least once, and its committed position never gets ahead of what was returned.
5. No partition belongs to two members of a cooperative group in the same generation.
6. When the faults end, everybody gets on within a bound. Nobody waits forever.
7. When all handles are dropped, no task and no connection is left.
   After the last producer handle is dropped, allow up to the delivery timeout to send pending records, plus the
   transaction timeout for a transactional producer to end its transaction. After this bound, stop retrying and fail
   unfinished work, even if the coordinator cannot be reached. Explicit producer close uses the caller's timeout.

Proven by `ProducerOrder.lean::known_copies_do_not_change_first_appearances` and
`ProducerOrder.lean::unreported_copies_do_not_change_reported_order`.
Checked by `check.rs::a_retried_batch_keeps_the_order_of_its_records`,
`check.rs::reordered_first_appearances_are_found`, and `check.rs::reordered_acknowledged_offsets_are_found`.

Each `Called` in the simulated application, including commits, replay commits and transactional
offset sends, records one return when the caller finishes or drops the wait. Dropping it before
a result records cancellation. This ends the wait, not the broker operation. It says nothing
about whether an append or commit took effect. A pending call stays open at the watchdog snapshot.
Partition loss and process kills can increase the cancellation count. Calls dropped by the kill
can record cancellation before `Died` clears remaining waits for that client. `GetsOn` times all
returns, including cancellations: a drop more than 150 seconds into a fault-free wait after calm
can expose a violation.
Proven for a single return by `SimWait.lean::return_preserves_other_waits`.
Checked by `histories.rs::a_dropped_worker_call_is_cancelled` and
`histories.rs::a_dropped_consumer_call_is_cancelled`.

A final end offset is not a snapshot of a quiet coordinator. After the input writers exit and again
when the group workers exit, wait for the sender tasks of surviving processes **before** checking
broker settlement and sampling the ends. A killed or powered-off host cannot send again. It need not
finish its client timeout, even if a replacement has the same name. The broker still has to settle.
`Producer::closed` observes termination without initiating close,
keeping a handle alive or changing the delivery deadline. It does not report delivery success.
Seed 388125 dropped a worker with `AddPartitionsToTxn` outstanding. The old transaction was already
done, but the sender could still enlist, append three records and abort. A `read_uncommitted` reader
must see those records before reporting completion. Keep the original faults, watchdog and log checks.
For a fixed list after joining, the drain time bounds every sender's last possible send
(termination or host death), by `ProducerShutdown.lean::final_end_needs_every_sender`.
The worker ordering is checked by the history below;
input writers also await delivery results in `records.rs::leave` and use the same drain, without a separate seed.
Checked by `life.rs::a_dropped_producer_sends_everything_and_ends`, `mod.rs::only_live_senders_hold_the_drain` and
`histories.rs::reader_waits_for_the_last_worker_append`.

Generated workers and consumers use session timeouts inside the classic broker defaults (6,000 to 1,800,000 ms).
Out-of-range timeouts belong in the rejection tests, not in workloads that must make progress.
An independent consumer can seek backwards during the workload. Once all writers have finished and
the final offsets are known, it reads to those offsets without asking to start over again.
A simulated group member can also seek backwards during the workload. Once the source writers finish
and the input ends are stable, its group starts draining and nobody starts another backward seek. An earlier seek is not done just
because its group already committed a high offset before it: the group must process and acknowledge a
commit through at least the old cursor. This obligation belongs to the group partition, not the member,
so a replacement can finish it after a revoke or a crash. A replay commit refused during a rebalance
leaves the obligation in place until a retry succeeds. Only then can group shutdown finish.
Proven by `ReplayDrain.lean::completion_requires_an_acknowledged_replay` and `ReplayDrain.lean::retry_keeps_debt`.
Checked by `histories.rs::a_group_drains_its_replay_before_closing` and `replays.rs::a_successor_can_finish_the_replay`.

A disconnected heartbeat can arrive after its retry and receive an assignment that the member never sees
(D-31). Like Java, the client can then stay idle even though the broker considers it stable. During drain,
an idle simulated application checks the stable group with the public Admin client. It replaces its consumer
only if the same member and epoch are still current and the broker assigned it partitions it is missing.
It records the mismatch, discards uncommitted work and subscribes again. It never assumes ownership from a
description. An empty local assignment alone is not evidence of a lost grant.
Proven by `ConsumerGroup.lean::agreement_prevents_replacement`.
Checked by `histories.rs::a_delayed_grant_is_recovered_by_the_application`.

A simulated application that cannot finish a transaction discards the failed work and rejoins before reading again.
If it loses membership while processing, it must not send the offsets as an anonymous producer: the broker
would not check ownership. Only a positive epoch and a nonempty member ID authorize a subscribed member to
send offsets. Proven by `ConsumerGroup.lean::no_anonymous_commit_after_loss`.
Checked by `histories.rs::a_slow_member_cannot_commit_as_an_anonymous_producer`.
It explicitly leaves even when it uses static membership: reusing a stable assignment could lose a pending cooperative
revocation and leave the partition unassigned. For an identified classic static member, the application confirms the old member's
removal before joining again, retrying at the current coordinator. Leave names the old member ID, not just its static
instance ID, so a delayed retry cannot remove the replacement. The replacement reads from the offsets the group
actually committed. Proven by `ClassicGroupParity.lean::lateLeaveKeepsReplacement` and
`ClassicGroupParity.lean::confirmedLeaveExcludesOldMember`. Checked by `histories.rs::a_moved_coordinator_does_not_skip_static_leave`.

A generated application is the only owner of its static member identity. If a delayed join fences it, or a
broker-assigned group rejects a restart because its previous member has not yet left or expired, the application
logs the error, drops that consumer without committing and creates another one with the same identity. The Kafka
client still reports fencing as a terminal error; an application must not use this recovery to replace another live owner.
A temporary group denial, group size limit or unknown server error injected on `ConsumerGroupHeartbeat`
can likewise end the membership permanently. The application records that terminal error and replaces the
consumer, whether static or dynamic. It does not resume a pending results transaction or commit its offsets.
Checked by `histories.rs::a_terminal_heartbeat_denial_requires_a_new_consumer`.

Generated applications set `metadata.max.age.ms` to 30,000, so a warm client refreshes metadata periodically
while there is still time to recover before the progress bound. An injected topic authorization or unknown
server error can temporarily hide a topic; the application reports any poll error and relies on normal
client refreshes to rediscover the topic, without forcing a request in response to the error. The default
for clients outside these workloads is unchanged.
Checked by `histories.rs::a_consumer_refreshes_metadata_after_a_temporary_denial`.
At a planned graceful rotation, if the identified static member saw topic authorization denied while polling
and still has an empty assignment, it confirms that its exact old membership is gone before replacing it.
Otherwise a static rejoin could preserve an empty assignment even after metadata recovers. On an abrupt
rotation, the old consumer drops without sending a leave. The application keeps the old member ID for the
same denial and empty assignment case. Only on restart, after the time away, it confirms removal of that
exact ID before subscribing. An empty assignment alone is not a reason to leave. No metadata retry is forced.
Proven by `ClassicGroupParity.lean::ungraceful_drop_does_not_confirm_leave`,
`ClassicGroupParity.lean::recover_only_at_one_end_of_a_rotation` and
`ClassicGroupParity.lean::confirmedLeaveExcludesOldMember`.
Checked by `histories.rs::a_denied_empty_static_member_leaves_before_its_next_shift` and
`histories.rs::a_dropped_static_member_recovers_on_restart`.

A rebalance can race a transactional offset commit without injected faults. The history records a rejection as a rebalance,
not an unexpected error, only when the coordinator rejected the same live member’s older classic generation
or consumer member epoch that it had previously assigned, and the wire request carried exactly the metadata and
offsets the application supplied, for existing partitions. All other `ILLEGAL_GENERATION` and `STALE_MEMBER_EPOCH`
replies still count as errors in fault-free
runs. This does not turn the offset call into a success: the application must discard the transaction and
leave before reading again.
Checked by `histories.rs::transactional_offset_rejections_during_rebalance_are_recovered`,
`histories.rs::a_heartbeat_can_advance_the_epoch_during_a_transaction` and
`histories.rs::a_static_restart_recovers_after_an_unreleased_instance`.

Planted bugs show that each of them would be noticed (V-20). The same histories run against real brokers, without
the faults that only a simulation can make, and must give answers of the same kind. So the simulation cannot be
nicer than Kafka is. The wire checker sends each request at every exact version supported by both the client
and the target broker, with any prerequisite state established first. Random histories additionally vary
request order, data, and refreshes of that state. Classic consumer-group histories encode subscriptions and
assignments using the consumer protocol; distinguishing fixture bytes go in the opaque user-data fields. The
checker compares the returned metadata and assignment bytes without lossy text decoding.
The owned single-broker fixtures use one simulated broker too,
so routing does not hide a closed connection. After an unanswered Produce the checker sends a version query
on that same socket before routing another request; this distinguishes silence from a disconnect. The checker
waits for the coordinator to answer a read-only request before group-related histories. Exact histories that
initialize a producer establish allocator readiness first by allocating and discarding a separate
anonymous identity on both sides. For exact histories that initialize a named transaction, Apache releases
with DescribeTransactions v0 must be able to read each fixture ID before sending the recorded frames. Neither
prerequisite initializes a named producer. A failed prerequisite is reported as setup, and the target InitProducerId
requests still send and compare all their normal replies. After observations it
settles initialized transactions before deleting their topics, so cleanup does not leave the broker retrying
transaction markers indefinitely. Setup and cleanup failures are reported separately.
It compares the first unequal answer or connection outcome
in causal order. It reports untested API/version pairs and names any allowed difference, its broker and
version, and why that difference does not invalidate the client check.

**Known counterexamples on Kafka 4.1.1.** Java is the reference for client behaviour (K-19), not a
reason to waive a history check. These seeds failed in the sweep at `79d6bd9`. Replay one at that revision with
`cargo run --profile sim -p kafka-sim -- --seed 16841 --twice --keep --history`.

- **Duplicates (13634, 16841, 29650).** For a nontransactional idempotent producer, let the broker
  append a batch but return `NotEnoughReplicasAfterAppend`. Acknowledge one or two subsequent batches
  in the same flight. Refuse a later batch before append with `RecordListTooLarge`, `InvalidRecord` or
  `InvalidTopicException`, respectively. Java's `TransactionManager` bumps the epoch and renumbers
  the pending retry from zero. With these responses injected in front of a real broker, a Java consumer
  read `[442, 444, 442, 450]`, `[56, 62, 68, 56]` and `[2782, 2784, 2786, 2782]` in the reduced cases.
  Without the later refusals the retries kept their original offsets. Java client and broker 4.4.0
  reproduced all three readbacks. Without the later refusals the controls read `[442, 444, 446, 448, 450]`,
  `[56, 62, 68, 74]` and `[2782, 2784, 2786, 2788]`.
- **Refused yet duplicated (526216).** At `4958a0c` record 49 was refused but appeared at offsets
  9 and 10. A reduced Java 4.4.0 control on Kafka 4.4.0 also returned `TopicAuthorizationException`
  for 49 and read `[49, 49]`. After one successful batch, send 49 and 51 in one flight. Let 49 append
  but return `RequestTimedOut`, refuse 51 with `TopicAuthorizationFailed` before append. The retry of
  49 uses the next epoch at sequence zero. Again let it append but report timeout, then refuse its next
  attempt with `TopicAuthorizationFailed`. Changing only the refusal of 51 to success kept 49's original
  sequence on retry and read `[49, 51]`. This remains an at-most-once violation, not a passing seed.
- **Duplicate after a sequence gap (57854).** Append 92 but report `NotEnoughReplicasAfterAppend`,
  acknowledge 94, refuse 96 with `PolicyViolation` before append. Kafka rejects 98 as out of sequence.
  Java retries 92 and 98 under the next epoch. Readback was `[92, 94, 92, 98]`, compared to
  `[92, 94, 96, 98]` when 96 was allowed through.
- **Duplicates after lost replies (62677, 75036).** Lose the replies to a flight of appends, then refuse
  a retry with `TopicAuthorizationFailed`. Java bumps the epoch and renumbers the other pending retries,
  even ones already appended. Two reduced flights for 62677 duplicated 543 and then 520, 533 and 545.
  For 75036, delay the last request until after the epoch bump. The old request fails with
  `InvalidProducerEpoch`, but the new copies of 241, 243, 245 and 247 are appended again. With no
  refusal, all three Java controls read each record once.
- **Stable groups with missing partitions (16648, 27821, 72339, 77727).** Restart a classic static
  leader before its session expires. It can stop after cooperative revocation but before the follow-up
  join, or with an empty assignment while topic metadata is unavailable (27821). Even after metadata
  recovers, Kafka can return `skipAssignment=true` in the same generation. In all four Java cases the
  broker reported a stable group with partitions still unassigned. Without the interrupted cooperative
  join the next generation assigned all partitions.
- **Interrupted cooperative transfers (118029, 120554, 129321).** In reduced Java cases, expire the
  static leader's poll timer after revocation (118029), restart it between joins with two topics
  (120554), or let a third member join during the follow-up rebalance and restart the leader after
  another revocation (129321). The leader rejoined with `skipAssignment=true` in generations 2, 2
  and 3, respectively. After heartbeats, the broker reported stable groups owning only two of three,
  one of two and two of three partitions. The uninterrupted controls assigned every partition in the
  next generation. In simulation at `79d6bd9`, 120554 still owed reads after a backward seek even though committed
  offsets are caught up.
- **Mixed cooperative group (233092).** In a Java reduction, a static leader owns four partitions.
  A static and a dynamic follower join. Deliver poll expiry to the leader after the generation 2
  revocation. It rejoins with `skipAssignment=true` in the same generation. After successful
  heartbeats from all three members the broker reports a stable group with only partitions 0 and 1
  assigned. Without expiry the followers take 2 and 3 in generation 3.
- **Static leader restart (244143).** In simulation at `79d6bd9` a transactional offset commit failed with
  `IllegalGeneration` and the application stopped during cleanup. Reproduce the membership part
  in Java with two dynamic followers and seven partitions across three topics. Restart the static
  leader after revocation but before the follow-up join. It rejoins generation 2 with
  `skipAssignment=true`. After heartbeats the stable group still owns only partition 0 of each
  topic. Without restart, generation 3 assigns the other four partitions to the followers.
- **Refusing the first retry (155688, 160717).** In reduced Java flights, lose the replies after
  append, then reject the first record's retry with `InvalidTxnState` or `RecordListTooLarge`,
  respectively. The other records restart at sequence zero under a new epoch. Readback was
  `[413, 415, 415]` and `[472, 474, 476, 474, 476]`. Without the refusal each record appeared once.
  These are schedules from the original sweep; 160717 no longer hits that flight with the heartbeat
  timing of `0e42367`.
- **Application replay loop (168722).** A single static KIP-848 consumer processes some polls for
  longer than its 6694 ms poll interval. The generated application has no periodic or per-batch
  commits and never goes idle long enough to commit. After a replay commit at 51 it keeps losing
  the partition and starting there again. In a reduced Java case with eight records per poll, wait
  for the broker to accept the temporary leave (epoch −2) between polls. The next two assignments
  both restarted at 51. A control committing each poll resumed at 59 and 67. This is different from
  a broker leaving a partition unassigned.

**Watchdog cases from the million-seed sweep.** The CLI allows 60 seconds of wall time for a
seed, including both executions with `--twice`. This is not a Kafka timeout. Replay the original
plan with the same checks outside that watchdog, for example:

```sh
SEED=749563 cargo test --locked --profile sim -p kafka-sim --features containers --test histories -- the_same_seed_does_the_same --exact
```

All four saved plans finished twice at `79d6bd9` and again at `ac6ffef`. Their printed histories
matched across revisions. The first three fail `GetsOn` after three simulated hours following
the end of faults. The group still commits other offsets, so the inactivity timer does not fire.

| Seed | Interruption of the static cooperative leader | Partitions left behind (committed → end) |
|---|---|---|
| 329139 | Killed, then restarted before session expiry | t0/1: 1 → 186 |
| 749563 | Poll expired during processing | t0/1: 81 → 113 |
| 890073 | Application restarted between shifts | t0/1: 0 → 38, t0/2: 7 → 183 |

Reproduce the handoff, not the full schedule, on Java and Kafka 4.4.0. Add one dynamic follower
while the static leader owns all partitions. Interrupt the leader after cooperative revocation
but before the follow-up join. For 329139 and 890073, stop and restart the static leader with
the same instance ID, using respectively one two-partition topic and two topics with three and
one partitions. For 749563, invoke the leader’s poll-expiry handler with one two-partition topic.
On return the leader saw `skipAssignment=true` in the same generation.
After successful heartbeats the broker reported a stable group with the follower empty and only
partition 0 of each topic assigned. In all three uninterrupted controls the follower received the
remaining partitions in the next generation. At `79d6bd9` the interrupted cases fail K-26 (`GetsOn`).

Seed 898987 passed. Its dynamic KIP-848 consumer could spend up to 15 seconds processing a poll
with an 11,446 ms poll interval. It committed only occasionally, reading 2,801 records with 839
distinct IDs before catching up. The run ended after 2,518.801 simulated seconds with no tasks or
connections left. In a Java 4.4.0 control starting at offset 64, let the poll interval expire after
each 12-record batch. Without commits three polls started at 64; committing each batch gave 64,
76 and 88.

This completes seeds 0 through 999999 at `79d6bd9`: 999,893 passed. The first reported violations
were 68 `GetsOn`, 20 `NoErrors`, 17 `Acknowledged`, one `Reading` and one `AtMostOnce`. No seed
failed repeatability. These totals describe the frozen revision, not a sweep of the current client.

**Stranded partitions since then.** The client now asks for partitions that nobody has or claims
after a static member comes back (K-27, [upstream](../upstream/static-cooperative-restart.md)). Of the 68
`GetsOn` seeds of that sweep, 60 pass with the look for forgotten partitions on top
of `64d0c5b`, among them all seeds under *Stable groups with
missing partitions*, *Interrupted cooperative transfers*, *Mixed cooperative group*, *Static leader
restart* and the three stranded watchdog cases. The other eight fail with and without it. In 328968,
358844, 595384 and 808770 the generated application stops reading for good after its `LeaveGroup` is
refused. 168722 is the application replay loop above. 312155 is the poll expiry case below.
441168 is the dynamic member case below. 659778 combines poll expiry with an unrelated
cancelled worker call. The Java results above still hold for Java.

**Poll expiry with no intervening commit (312155).** On replay at `2adb06a`, group-1's static
client 3 owns t0/0. It has no automatic or per-record commits; the generated application commits
on idle polls. A processing pause can last 15,000 ms against a 10,246 ms poll interval
and a 10,246 ms session timeout. After
committing 56 it keeps reading, but loses its position before catching up. There are 467 poll
expirations and 467 releases followed by reassignment in generation 2. Each new reader starts at
56; the highest record offset reached is 190. The unchanged history fails GetsOn at 56 of 299.
This is a generated application that does not make durable progress, not an unowned partition.
Do not treat re-delivery as progress or carry uncommitted positions across membership loss.

A two-member classic group on a Kafka 4.4.0 broker with the Java 4.4.0 client reproduced the
rewind, not the full generated history. The static member paused for 15 seconds with the same
poll and session timeouts as above. It reported loss and rejoined with a new member ID before
broker eviction. Both peers stayed in generation 2. With no stored offset and earliest reset it
went from position 2 to reading offset 0; with 5 stored it went from position 7 to reading 5.

**A worker lost its partition (659778).** At `7391f4c` the watchdog also listed client 5's
`send results` call as open. Its group-0 worker lost t0/1 at 2.603 s, four milliseconds after
starting that call. Recording the dropped wait as cancelled leaves every other event unchanged.
The real GetsOn failure remains: in group-1 static client 3 processes t0/1 with a 7,487 ms poll
interval and pauses up to 15,000 ms. It commits 7, repeatedly loses uncommitted progress as in
312155, and the group stays at 7 of 339. The replay logs 731 classic poll expirations.

**Poll expiry without any commit (441168).** In the unchanged replay at `388a69c`, dynamic
client 1 is the only member of group-1. It can pause for 15,000 ms between polls against a
7,728 ms poll interval. Its random commit probability is zero and it never reaches an idle
commit. In three simulated hours without a fault it expires 722 times, gets 723 assignments
and never commits any of t0's three partitions. The group remains at zero against ends 64,
22 and 35. This is another generated application GetsOn failure, not a missing grant.

In an isolated Java 4.4.0 control on Kafka 4.4.0, a single dynamic consumer paused for 15 seconds
with the same poll interval, earliest reset and no commits. It sent epoch −1 and reported loss
of all three partitions on the next poll. The same member ID rejoined at epoch 4 instead of 2.
The partitions had reached positions 2, 1 and 1; each returned offset 0 again.
