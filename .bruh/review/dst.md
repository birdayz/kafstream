---
lens: dst
applies:
  - "crates/**/*.rs"
  - "crates/**/Cargo.toml"
  - "Cargo.toml"
  - "docs/spec/**"
  - "proofs/**/*.lean"
references:
  - docs/spec/12-correctness.md
  - docs/spec/03-checkpoints.md
  - docs/spec/04-state.md
  - docs/spec/02-api.md
---
Deterministic simulation testing (DST) comes first in this repository. The whole system, with
several instances, Kafka, object storage and crashes, has to run on one thread with simulated
time, and the same seed has to give the same run, step by step. Correctness trumps performance
and developer experience here. So ask of every change: would the simulation see it, could it
repeat it, and what happens if the process dies, hangs or loses an answer at each point where
it waits?

The rules V-10 to V-24 in `docs/spec/12-correctness.md` say what the simulation is, and their
status says how much of it exists. Do not ask for parts that are only planned; ask that the
change does not stand in their way.

### dst/world — Time, randomness, threads and connections come from outside
Severity: high
Check: new calls that the simulation cannot control. Time: `std::time::Instant::now`,
`SystemTime::now`, `Timestamp::now`, `chrono`/`jiff` "now". Randomness: `rand::rng`, global
`fastrand`, `Uuid::new_v4`, anything seeded by the operating system. Execution:
`std::thread::spawn`, `spawn_blocking`, `block_in_place`, a new runtime, `rayon`. The outside:
`TcpStream`, `reqwest`, `std::fs`, `std::env` and process IDs deep inside the library instead
of at its edge. New dependencies that do any of this on their own. SlateDB opened without the
clock and the seed it accepts.
Verify: name the call, and what would differ between two runs with the same seed, or what would
block or escape the single simulated thread.
Not a finding: `tokio::time` and `tokio::spawn` on the current runtime, which run in simulated
time as they are, and are what new code should use until V-10 is built; the one place that implements
the real world; code that never runs in a
simulation (`crates/kafstream-cli`, `crates/orders`, `build.rs`, benchmarks); time that is only
measured for statistics and never decides anything; what was there before, such as SlateDB without
a seed in `state.rs` and `KSTREAMS_CRASH` in `task.rs`.

### dst/order — Nothing depends on an order that chance decides
Severity: high
Check: iterating over a `HashMap` or `HashSet` with the default hasher when the order reaches
requests, output, logs of protocol steps, or which of several things is done first;
`tokio::select!` without `biased` where several branches can be ready; sorting that leaves ties
in an order that can vary; taking any one element of a map, such as `values().next()`; decisions by address or thread; results of `join_all` or
`FuturesUnordered` used in the order of completion without a reason why that is fine.
Verify: show how two orders lead to two different sequences of requests or records.
Not a finding: a map that is only looked up, never iterated; iteration whose result is sorted,
summed or put into another map; a fixed hasher whose seed does not change.

### dst/interrupted — Right at every point where it waits
Severity: blocker
Check: every new or moved `.await` in code that has effects outside the process, and every old one
whose assumptions the change breaks, for example that a task has one source. Assume that the
process dies exactly there; that it hangs there, a successor takes over, and it then goes on;
that the request succeeded although the answer was lost. Look for state in memory that is
already ahead of what is durable, effects that are repeated on a retry, a future dropped by
`select!` or a timeout halfway through, and steps whose order matters (open the database, take
the producer, read the offsets).
Verify: give the history step by step, with the owner of each step, and the wrong result: a
record lost or counted twice, state that does not belong to the offsets, a reader that sees
something that was never committed.
Not a finding: an interruption after which the task starts again from its last checkpoint and
nothing outside has seen a difference.

### dst/versions — Old and new versions run at the same time
Severity: high
Check: anything that outlives the process or that instances share: names and IDs of stores, metadata of
offsets, files next to the state, transactional IDs, the group protocol, formats. Assume a rolling
update: tasks move back and forth between the old and the new version, an old instance restarts in
the middle of it, two versions start in the same moment, and later the update is taken back. Shared
files need a conditional write; what one task needs belongs into its own database, which has exactly
one writer.
Verify: give the order of versions and starts, and the wrong number or lost state at its end.
Not a finding: a change that makes the old version fail with a clear message instead of computing
something wrong, if the specification says so.

### dst/faults — New dependencies on the outside can fail in the simulation
Severity: high
Check: a new kind of request to Kafka, object storage or a catalog, or a new assumption about how
one of them behaves. It needs a place where the simulation can delay it, fail it, or let it
succeed without an answer. Assumptions belong into the table of `12-correctness.md`, with a test
against the real system. Retries need a limit in simulated time. Errors have to be told apart:
try again, give up, or somebody else has taken over. `OnError::Retry` is meant to go on forever (A-20).
Verify: name the request or assumption, and the fault that nothing in the change handles or can
inject.
Not a finding: another use of a request that is already simulated, with the same assumptions.

### dst/pure — Decisions are functions, effects are separate
Severity: medium
Check: new protocol logic (what to commit, when a window closes, who owns a task, what to do after
an error) that can only be reached through real connections, because it is written into the same
function as the requests. Such logic belongs into a function from state and event to new state
and what to do next. Tests, simulation and the comparison with the Lean model all use it there.
Verify: name the decision, and what one has to start today to test it.
Not a finding: a request with a simple check of its result; splitting code that decides nothing.

### dst/covered — The simulation gets to see new behaviour
Severity: high
Check: a new operator, setting, state machine or kind of output. Once the simulation exists, it has
to be part of what is generated at random, and of the reference that computes the right result.
Until then, a test with `TestDriver` or a unit test runs it, and a rule in `docs/spec` says what is right. A
changed protocol also changes the Lean model in `proofs/`. `TestDriver` processes one record at a time,
so code that handles chunks needs a test with chunks.
Verify: name what was added, and that a run with it wrong would still pass everything.
Not a finding: a refactoring that existing tests and the simulation already go through.

### dst/reproducible — A failure can be repeated
Severity: high
Check: tests that sleep and hope, wait for real time, depend on the speed or load of the machine, on
fixed ports, on the order of tests or on state that others leave behind; random tests that do not
print their seed, or cannot be started with it; assertions about counts that depend on timing
("at least 15 crashes" within some time); a retry that hides a failure. Errors and logs that leave out what is
needed to repeat the case: topic, partition, offset, checkpoint, owner.
Verify: say what differs between a run that passes and one that fails, or what information is
missing afterwards.
Not a finding: tests with real systems in `crates/orders/tests` and `crates/kafka-client/tests`,
which exist to check assumptions, as long as they do not claim to cover rare orders of events.
