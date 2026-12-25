# Specification

What kstreams-rs does, and why. **This comes before the code:** behaviour is written down here first, then
built. If the code does something else than a rule says, one of them is wrong and gets fixed.

| Document | What it specifies | State |
|---|---|---|
| [01 Model](01-model.md) | Tasks, partitions, order | done |
| [02 API](02-api.md) | What users write: streams, tables, types, errors, tests | building |
| [03 Checkpoints](03-checkpoints.md) | Transactions over state, input and output; takeover | done |
| [04 State](04-state.md) | Stores, memory, changes between versions, reading from outside | partly |
| [05 Time](05-time.md) | Event time, idle inputs, alarms | planned |
| [06 Windows](06-windows.md) | Tumbling, hopping, session and calendar windows | planned |
| [07 Joins](07-joins.md) | Stream and table joins | planned |
| [08 Outputs](08-outputs.md) | Topics, Iceberg tables, other systems | partly |
| [09 Operations](09-operations.md) | Starting, scaling, the command line, the agent skill | partly |
| [10 Performance](10-performance.md) | Budgets, how we measure, what comes next | partly |
| [11 Kafka client](11-kafka-client.md) | Our own client | partly |

## Rules

Each rule has an ID that never changes, and a status:

- **done**: built, and the test or proof behind it is named. If there is none, it says `No test:` and why.
- **building**: specified, and the code is being written.
- **planned**: specified, no code yet.
- **open**: not decided. The text says what the options are.

`dev/check-spec.py` checks that IDs are unique, and that the tests and theorems behind the `done` rules exist.
It cannot tell whether a test really checks its rule, so look at that in reviews.

## How to change something

1. Change the rule here, or add one. Say why, if it is not obvious.
2. Write the test, then the code.
3. Set the status. Spec, test and code go into the same commit.

The reasons are part of the spec, under "Why". Measurements are in [BENCHMARKS.md](../../BENCHMARKS.md), proofs
in [proofs](../../proofs/README.md).
