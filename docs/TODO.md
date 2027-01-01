# Open work

## Runtime stability

- [x] Support sticky, weighted and custom task assignment ([#5](https://github.com/birdayz/kafstream/pull/5)).
- [x] Skip the empty prefix when `Map::drain` resumes ([#6](https://github.com/birdayz/kafstream/pull/6)).
- [x] Reclaim drained entries once the database has applied their deletions ([E-15](spec/19-elasticity.md)).
- [x] Run a six-hour expiry soak on `59110c9` (Kafka 4.4.0, four partitions, local S3-compatible
  storage). At 10,000 records/s, each task drained 150,000 keys per minute. A `read_committed`
  reader verified all 216 million results in partition order, without gaps or duplicates. No task
  restarted. Sampled lag stayed at or below 9,000 records and ended at zero. Object storage averaged
  10.7 requests/s. The median per-partition, per-minute p99 from expiry to committed read was 1.17 s.
  Median cached state was 174 MiB each hour. Median process RSS rose from 915 MiB in hour 3 to
  952 MiB in hour 6, so the run did not establish a flat RSS trend.
- [ ] Stop SlateDB workers after failed recovery ([H-7](#storage)).
- [ ] Continue the [Java 4.4.0 parity queue](#kafka-client-java-440-parity).

## Kafka client: Java 4.4.0 parity

- [ ] **Maybe report the static cooperative restart bug upstream.** The client already avoids the stranded
  partition (K-27). The patch and the ticket text are in
  [upstream/static-cooperative-restart](upstream/static-cooperative-restart.md).

Work in this order under [K-19 and K-27](spec/11-kafka-client.md). For each gap, capture the
Java result and a failing Rust case first. Check both the application result and the wire requests.
Keep correctness failures visible even when Java reproduces them. Record whether the difference
belongs to the client, the simulated broker or the generated application.

### Next

- [ ] **Commit ordering (KIP-848).** Hold the last async commit, complete a nonempty sync request
  first and check that the caller still waits within its original deadline. Fail the async commit:
  its callback gets the error, not the sync caller. Port `AsyncKafkaConsumerTest.testCommitSyncAwaitsCommitAsyncButDoesNotFail`
  and strengthen the two existing completion tests. Also check the Java 4.4.0 control: an explicit
  empty async commit followed by empty sync can complete while an older reply is withheld.
- [ ] **Assignment during metadata resolution (seed 276189).** The client received partition 2,
  but the drain check saw an empty assignment just before its topic ID resolved. Reproduce the
  same-epoch partial acknowledgement with the Java membership manager. In a separate two-member
  wire probe, the grant kept epoch 2 on 4.1.1 but advanced from 2 to 3 on 4.4.0. Compare broker
  assignment intervals before attributing the difference to the client. Distinguish a grant being
  resolved from a lost reply using public observations. Keep the lost-grant case (7659), the
  no-fault failure and the original workload as controls. See [D-31](spec/13-simulation.md).
- [ ] **Wire version audit.** Compare Java's stable API ranges, broker `ApiVersions`, Rust codec
  ranges and the version selected by each client call. Start with `ListOffsets`, `TxnOffsetCommit`
  and `InitProducerId` (v6 is unstable in 4.4.0). Check old and new brokers, flexible headers,
  tagged fields and null versus empty collections. Compare frames with Java in both directions,
  including the custom Produce body. Report unsupported and intentionally capped versions separately.
- [ ] **Replay the million-seed sweep.** Keep the frozen revision and the current client results
  separate. For every distinct failure, save a reproducer and a Java control. Prioritize ambiguous
  appends across producer epoch changes, then the `GetsOn` seeds 312155, 441168 and 659778, where every
  partition behind has an owner. Check ownership,
  ordering and liveness independently of Java agreement. See [reduced cases](spec/24-kafka-client-parts.md).

### Following batches

- [ ] **Upgrade regressions.** Recheck 4.1.1 evidence for shared OffsetFetch, heartbeat backoff,
  leave ordering and producer retries on 4.4.0. Keep old broker fixtures as compatibility tests.
- [ ] **Consumer lifecycle (KIP-1092, KIP-848).** Compare close with a pending async commit at
  deadline, coordinator loss while leaving and commits in rebalance callbacks. Document any public
  API gap: Java can report a close timeout; Rust `close_with` currently returns no result.
- [ ] **Classic assignment (K-27).** Turn each documented divergence into a paired Java/Rust
  fixture. Compare claims, assignments and follow-up joins across generations with mixed leaders.
- [ ] **Share groups (KIP-932).** Inventory the client surface separately from Admin and broker
  support. Start with join, heartbeat and leave, then fetch, acknowledgement, expiry and redelivery.
  Test each on 4.4.0 with the required broker features enabled.
- [ ] **Remaining Java tests.** Group open tests by observable behavior, starting with offset
  validation, request/response serialization and telemetry (KIP-714). Recheck skips for behavior
  hidden behind Java-specific test machinery. A port needs assertions, a skip needs a reason.

Run `python3 dev/java-tests.py --check` against the checkout from `dev/java-client.sh` and
`python3 dev/java-tests.py --open` for the live queue. At the 4.4.0 upgrade: 1,729 names match
ports, 1,752 are skipped and 1,721 are open out of 5,202. All 863 newly seen names start open.
Trace the 203 missing port names to moved, renamed or deleted tests, starting with the Admin
test split. Compare assertions before updating a citation. Counts are not behavioral coverage.

## Storage

- H-7: Make sure SlateDB shuts down the workers of a failed build. In 0.18.1 a replay error
  after the workers have started can leave them polling the manifest, with no database handle
  for the caller to close. Check a failed log GET with the runtime left running, without a new
  owner to fence the old one.
