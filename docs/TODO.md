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

## Stream processing roadmap

The [comparison with Kafka Streams and Flink](comparison.md) describes what works today. These are the
next capabilities to design, in order. Each needs a specification before implementation.

1. [ ] **Versioned state and temporal joins.** Look up the price in effect when a late order was
   placed. Define how long to keep versions, how long to wait for late prices and what to do when history
   is missing. Test out-of-order prices, deletions and recovery at the retention boundary ([J-6](spec/07-joins.md)).
2. [ ] **Per-key timers in event time and processing time.** Reset a customer's deadline on activity and
   cancel it on payment. Test a crash just before firing and recovery after the deadline in deterministic
   simulation. Specify what replay can reproduce. [T-9 to T-12](spec/05-time.md) and [A-41](spec/02-api.md)
   are shelved. Revisit T-13, which currently rules out real-clock alarms, before adding processing time.
3. [ ] **Maintained foreign-key table joins.** A customer rename updates every matching order, keyed by
   order ID. Test reassignment, deletion on either side and takeover halfway through a large fan-out.
4. [ ] **Broadcast updates to replicated reference tables.** Make a rules table available to every task without
   repartitioning the events. Specify when a new task can start, how stale a lookup can be and how to
   handle updates, deletions and recovery during the initial load.
5. [ ] **Explicit watermark strategies.** Specify how much disorder each source allows and when idle inputs
   stop holding back time. Test a silent input that resumes late, a future timestamp and a slow writer
   across a repartition, including after takeover. Compare with [T-1 to T-4](spec/05-time.md).
6. [ ] **Backpressure and time progression.** Show which input or upstream writer holds back task time and
   which downstream step blocks output. Extend the [task activity metrics](spec/20-telemetry.md) and verify
   the diagnosis with a slow sink, a cold state read and an idle partition.

### Stream–table joins

- [x] Let a join [wait on a miss](spec/07-joins.md#wait-on-a-miss). Test takeover
  with no more input, both before the first update and partway through release.
- [ ] Decide how to identify late tick outputs in dead letters. Delayed matches have a timestamp
  and headers but no original input record to send ([W-6](spec/06-windows.md)).

### API and measurements

- [ ] Define how `scan` and `get` can round-trip keys with `/` inside a field of a composite key
  without changing existing key spellings ([R-7](spec/09-operations.md)).
- [x] Rename `key_by(name, key)` to `repartition(name, key)`. The topic name and `.partitions(n)`
  behavior stay the same ([A-12](spec/02-api.md), [R-14](spec/09-operations.md)).
- [ ] Run the [repartition benchmark](comparison.md#performance) on all three engines. Publish throughput,
  committed latency and recovery time alongside correctness checks and resource costs.

### Longer term

- [ ] Compare ordered expiry per partition with independent per-key deadlines. Test a restart mid-drain
  and equal deadlines. Require the same ordering from each engine within each test.
- [ ] Detect event sequences such as three failed logins followed by a success within ten minutes.
  Define overlapping matches, late events and timeouts for complex event processing (CEP).
- [ ] Restore a consistent snapshot of a whole topology, migrate state between versions and redistribute
  it when parallelism changes. [Live repartitioning](spec/14-repartitioning.md) remains shelved.
- [ ] Coordinate multiple replayable sources beyond Kafka. Run a bounded backfill to declared end
  positions and verify final windows, timers and output against a streaming run.

## Kafka client: Java 4.4.0 parity

- [ ] **Maybe report the static cooperative restart bug upstream.** The client already avoids the stranded
  partition (K-27). The patch and the ticket text are in
  [upstream/static-cooperative-restart](upstream/static-cooperative-restart.md).

Work in this order under [K-19 and K-27](spec/11-kafka-client.md). For each gap, capture the
Java result and a failing Rust case first. Check both the application result and the wire requests.
Keep correctness failures visible even when Java reproduces them. Record whether the difference
belongs to the client, the simulated broker or the generated application.

### Next

- [x] **Commit ordering (KIP-848).** The sync result waits for the last async completion, not its
  success. The empty async exception and the shared deadline match Java 4.4.0 (K-24).
- [x] **Warm assignment (seed 276189).** The returning consumer now reads the initial shared
  metadata snapshot (K-24). The unchanged no-fault seed passes; 7659 still detects lost grants.
- [ ] **Cold assignment during resolution.** An empty public assignment and unchanged member
  epoch alone cannot distinguish an unresolved grant from a lost reply. In a two-member wire
  probe, the grant kept epoch 2 on 4.1.1 but advanced from 2 to 3 on 4.4.0. Compare broker
  assignment intervals separately. See [D-31](spec/13-simulation.md).
- [ ] **Wire version audit.** Compare Java's stable API ranges, broker `ApiVersions`, Rust codec
  ranges and the version selected by each client call. `ListOffsets` now negotiates through v11
  (K-25). The general producer negotiates `TxnOffsetCommit` v6 with topic IDs. `BatchProducer`
  uses v4 or earlier for V1 and v6 with topic IDs or v5 with names for V2. Its `InitProducerId`
  uses stable versions up to v5. Both producers use EndTxn through v4 for V1 and require v5
  for V2, including after a coordinator change.
  Batch Produce negotiates v13 with distinct IDs outside V1. Its custom encoder has Java
  4.4.0 body controls across v3–13 for three uncompressed, nontransactional cases.
  Explicit Admin feature queries negotiate v0–5. Setup can retry through v5 but still starts
  with v4. Switching to v5 first adds a round trip on the simulated 4.1.1 broker. In that run
  client seed 94 failed with `Produce: InvalidProducerEpoch` after a delayed request aborted
  the transaction at 3.252 s. The busy broker throttle now passes with a v5-first probe after
  preserving v0 replies in the fault link (D-19). Both pacing cases pass after the broker
  verification retry (D-29). Resolve the lost
  regression triggers in seeds 56, 7659 and 388125 without weakening the checks.
  Send the known cluster and node together and handle REBOOTSTRAP_REQUIRED (KIP-1242).
  Check old and new brokers, flexible headers,
  tagged fields and null versus empty collections. Compare frames with Java in both directions,
  including the custom Produce body. Report unsupported and intentionally capped versions separately.
- [ ] **Replay the million-seed sweep.** Keep the frozen revision and the current client results
  separate. For every distinct failure, save a reproducer and a Java control. Prioritize ambiguous
  appends across producer epoch changes. Seeds 312155, 441168 and 659778 still fail after
  repeated poll expiry. Check ownership,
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
