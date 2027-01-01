# Specification

What kafstream does, and why. **This comes before the code:** behaviour is written down here first, then
built. If the code does something else than a rule says, one of them is wrong and gets fixed.

| Document | What it specifies | State |
|---|---|---|
| [01 Model](01-model.md) | Tasks, partitions, order | done |
| [02 API](02-api.md) | What users write: streams, tables, types, errors, tests | building |
| [03 Checkpoints](03-checkpoints.md) | Transactions over state, input and output; takeover | done |
| [04 State](04-state.md) | Stores, memory, changes between versions, reading from outside | partly |
| [05 Time](05-time.md) | Event time, idle inputs, ticks, alarms | done, alarms shelved |
| [06 Windows](06-windows.md) | Tumbling, hopping, session and calendar windows, tables in groups | done |
| [07 Joins](07-joins.md) | Stream and table joins | done, historical lookup open |
| [08 Outputs](08-outputs.md) | Topics, Iceberg tables, other systems | partly |
| [09 Operations](09-operations.md) | Starting, scaling, the command line, the agent skill | partly |
| [10 Performance](10-performance.md) | Budgets, how we measure, what comes next | partly |
| [12 Correctness](12-correctness.md) | Proofs, simulation, and what each part has to guarantee | partly |
| [13 Simulation](13-simulation.md) | The simulated world: Kafka, storage, faults | building |
| [14 Repartitioning](14-repartitioning.md) | Another number of partitions while the application runs | shelved, proven |
| [15 Blocking](15-blocking.md) | One record that cannot go on holds up only its key | shelved, proven |
| [16 Write-ahead log](16-wal.md) | Our own log of changes, one for all tasks of an instance | done |
| [17 Early results](17-early-results.md) | Results that can be read before the checkpoint, and are taken back if it does not come | done, through `repartition_by` planned |
| [18 Schema registry](18-schema-registry.md) | How other tools find out what is in a topic: Confluent and Redpanda, protobuf, JSON and Avro | done |
| [19 Elasticity](19-elasticity.md) | Uses the memory and CPU that the container has, and more if it gets more while it runs | done |
| [21 At least once](21-at-least-once.md) | Results that do not wait for a checkpoint, and can come again after a crash | done, repairs planned |
| [22 Functions](22-functions.md) | Each function runs once, and can wait in the middle | done |
| [23 Threads](23-threads.md) | One tokio runtime, and who decides what runs next | done |
| [20 Telemetry](20-telemetry.md) | Logs, metrics and traces, with OpenTelemetry | done |
| [11 Kafka client](11-kafka-client.md) | Our own client | partly |
| [24 Parts of the Kafka client](24-kafka-client-parts.md) | How it is built, and how it is tested | partly |

## Priorities

1. **Correctness.** Nothing trumps it. State machines are proven before they are built, and the whole system
   runs in deterministic simulation. See [12](12-correctness.md).
2. **Performance and developer experience**, side by side.

## Scope

The goal is to let Rust applications express the same stream processing workloads as Flink while keeping
kafstream **S3-first and library-only**. The application runs the processors. Durable state lives in object
storage. A deployment must not require persistent local disks, a separate processing cluster, a scheduler
service or a kafstream daemon. See the [comparison with Kafka Streams and Flink](../comparison.md).

## Order of work

Done: the application refuses to start if a source has another number of partitions than before (R-5), the time
of a task (T-1 to T-8), ticks (T-14), windows (W-\*), tables in groups (W-14), own aggregations (A-28 to A-30),
functions that run once (F-\*), one tokio runtime (H-\*), same-key joins, sending less often (A-31), sinks that
write at least once (O-24), the number of partitions of a `repartition_by` (R-14), and [at least
once](21-at-least-once.md) as another choice for Kafka output (L-1 to L-8).

See [open work](../TODO.md) for runtime fixes and the feature roadmap. Reducing object storage requests
while the application is idle is also open.

**Shelved:** parking a single key
([15](15-blocking.md)), another number of partitions while the application runs ([14](14-repartitioning.md)),
the types that keep state movable for that (A-42 to A-44), alarms per key (T-9 to T-12), and batches and lookups
(A-45 to A-50). A roadmap item does not change the status of these rules. The partition remains the unit
of work, state and recovery (M-2).

## Rules

Each rule has an ID that never changes, and a status:

- **done**: built, and the test or proof behind it is named. If there is none, it says `No test:` and why.
- **unproven**: built and tested, but the proof that [12](12-correctness.md) requires is missing.
- **building**: specified, and the code is being written.
- **planned**: specified, no code yet.
- **shelved**: an idea that has been thought through, but nobody is going to build it now. Other rules must not
  depend on it.
- **open**: not decided. The text says what the options are.

`dev/check-spec.py` checks that IDs are unique, and that the tests and theorems behind the `done` rules exist.
It cannot tell whether a test really checks its rule, so look at that in reviews.

## How to change something

1. Change the rule here, or add one. Say why, if it is not obvious.
2. If it is about a state machine: the model and the proof (V-1).
3. Write the test, then the code.
4. Set the status. Spec, test and code go into the same commit.

The reasons are part of the spec, under "Why". Measurements are in [BENCHMARKS.md](../../BENCHMARKS.md), proofs
in [proofs](../../proofs/README.md).
