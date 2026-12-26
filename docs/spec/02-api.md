# 02 API

The best developer experience of any stream processing library is a goal in itself. Only correctness comes
before it. These principles decide in case of doubt:

1. **If you know `Iterator`, you know this.** Same names, same signatures, values are moved.
2. **Your types, everywhere.** No wrappers, no serializers as arguments, no `Any`.
3. **What stays has a name and a type.** Topics and state outlive the process, so they are declared. Nothing
   else needs a name.
4. **Expensive things are visible.** Only `key_by` moves records through Kafka. Only `clone` copies values.
5. **Mistakes show up early:** in the compiler if possible, then at the start with the place in the code, and
   only then at runtime.
6. **Tests need nothing.** No Kafka, no containers, no sleeping.

```rust
const ORDERS: Topic<(), Order> = Topic::new("orders");
const TOTALS: Topic<CustomerId, Totals> = Topic::new("totals");

fn topology() -> Topology {
    let t = Topology::new("order-totals");
    t.stream(ORDERS)
        .filter(|o| o.paid)
        .key_by("by-customer", |o| o.customer.clone())
        .aggregate("customers", |t: &mut Totals, o| {
            t.orders += 1;
            t.cents += o.cents;
        })
        .to(TOTALS);
    t
}
```

## Topics and stores

**A-1** (done) `Topic<K, V>` is a name with types, usually a `const`. Reading or writing it with other types
does not compile. `Topic::named` takes a name that is only known at runtime.
Checked by `topic.rs`. The example there has to fail to compile.

**A-2** (done) `Store<K, V>` does the same for state. Operators with state take a `Store` or a plain name. With
a `Store`, closures need no type annotations.
Checked by `api.rs::typed_stores_need_no_annotations`.

**A-3** (done) Two stores with the same name, or two `key_by`, are an error at the start. The message has file
and line of both.
Checked by `topology.rs::problems_are_reported_with_their_place`.

## Keys

**A-4** (done) `String`, `Vec<u8>`, `Bytes`, `u32`, `u64`, `i32`, `i64` and tuples are keys, and structs with
`#[derive(Key)]`. `()` is for topics without keys.
Checked by `key.rs::composite_keys_keep_their_order`,
`api.rs::headers_pass_through_and_keyless_topics_stay_keyless`.

**A-5** (done) A single string or number looks the same as from the Java serializers. So does a struct with one
field.
Checked by `key.rs::single_keys_are_like_those_of_the_java_client`.

**A-6** (unproven) Keys with several parts sort like their parts, one after the other. Strings end with `00 01`,
with `00` escaped as `00 FF`; negative numbers come first.
Checked by `key.rs::composite_keys_keep_their_order`.

*Why:* so a scan by prefix finds everything of a customer, and windows can be stored by time.

**A-7** (done) A record without a key cannot reach an operator with state. That is an error of the record
(A-20), and the message suggests `key_by`.
Checked by `api.rs::state_needs_a_key`.

## Values

**A-8** (done) Values are protobuf messages of `prost`, types with `#[derive(Json)]`, strings, bytes, numbers
and `bool`. Other formats implement `Value`.
Checked by `value.rs::formats`.

**A-9** (done) Strings and numbers look the same as from the Java serializers, not like protobuf wrappers.
Checked by `value.rs::formats`.

**A-10** (done) If a type is not a key or value, the compiler error says which derive is missing.
No test: looked at by hand.

## Streams

An operator changes only what the table says. Everything else of the record stays.

| Operator | Function | Result | Key | Time, headers |
|---|---|---|---|---|
| `filter` | `Fn(&V) -> bool` | the same record, or none | same | same |
| `map` | `Fn(V) -> W` | one record | same | same |
| `filter_map` | `Fn(V) -> Option<W>` | one or none | same | same |
| `flat_map` | `Fn(V) -> impl IntoIterator<Item = W>` | any number, in order | same | same |
| `try_map` | `Fn(V) -> Result<W>` | one, or an error (A-20) | same | same |
| `inspect` | `Fn(&V)` | the same record | same | same |
| `merge` | another stream | all records of both | same | same |
| `key_by(name)` | `Fn(&V) -> K2` | the same value | **new** | same |
| `records` | | `Record<K, V>` as the value | same | same |
| `values` | | the value of each `Record` | same | those of the `Record` |
| `process(store)` | `Fn(&mut State<S>, Record<K, V>, &mut Context<W>) -> Result<()>` | any number | same | same |
| `to(topic)` | | ends the stream | | |
| `for_each` | `Fn(V)` | ends the stream | | |

**A-11** (done) The table above. `merge` keeps the order within each stream, and there is no order between the
two before M-7 is built.
Checked by `topology.rs::merged_streams_share_their_state`, `Events.lean::exactly_once_sources`,
`api.rs::stateless_operators`, `api.rs::records_give_access_to_key_time_and_headers`,
`api.rs::process_has_state_and_any_number_of_results`.

**A-12** (done) `key_by` writes to the topic `<application>-<name>-repartition` and goes on in another
sub-topology. The topic is created with as many partitions as the source.
Checked by `api.rs::key_by_moves_records_to_a_new_key`, `crash.rs::at_random_with_repartitioning`.

**A-13** (done) To use a stream twice, clone it. What comes before the clone runs once per record. The value is
cloned for all uses but the last one.
Checked by `api.rs::what_comes_before_a_clone_runs_once`.

**A-14** (done) A stream that does not end anywhere is a compiler warning.
No test: looked at by hand.

**A-15** (done) `Record` has a public `value`, `timestamp` and `headers`. The key can be read but not changed,
because the record would be in the wrong partition. A record that was made without a time gets that of the
record it replaces.
Checked by `api.rs::records_give_access_to_key_time_and_headers`.

**A-16** (done) `State<S>` is used like an `Option<S>`. It only counts as changed if the function gets mutable
access to it. `None` deletes the state.
Checked by `store.rs::state_counts_as_changed_only_if_it_was`,
`api.rs::process_has_state_and_any_number_of_results`.

**A-17** (done) `for_each` runs at least once per record: again after a crash, for everything since the last
checkpoint. All other outputs are exactly-once (see [08](08-outputs.md)).
No test: comes with the simulation.

## Tables

| Operator | Function | Value of a key |
|---|---|---|
| `aggregate(store)` | `Fn(&mut A, V)` | starts as `A::default()`, updated by each record |
| `count(store)` | | number of records |
| `reduce(store)` | `Fn(V, V) -> V` | all values combined, the older one is first |

**A-18** (done) The table above.
Checked by `api.rs::typed_stores_need_no_annotations`, `topology.rs::merged_streams_share_their_state`,
`Aggregate.lean::totals_correct`.

**A-19** (done) A table is used in two ways. `to(..)` writes the current value of each key that changed, once
per checkpoint. `changes()` is a stream with the new value after each change. Records from a table have no
headers.
Checked by `api.rs::a_table_sends_once_per_checkpoint_or_every_change`, `Changelog.lean::results_correct`.

*Why no option for it:* the names say what happens. Most users want the first, which saves a lot of records.

## Own aggregations

**A-28** (planned) An aggregation that is used more than once, or has settings of its own, is a type:

```rust
trait Aggregate<In> {
    /// What is kept for each key.
    type State: Value + Default;
    /// What comes out.
    type Out;
    fn add(&self, state: &mut Self::State, input: In);
    /// Joins the state with that of later records.
    fn merge(&self, state: &mut Self::State, later: Self::State);
    fn result(&self, state: &Self::State) -> Self::Out;
}
```

`aggregate_with(store, aggregation)` uses it. State and result are different types, so an average keeps sum and
count, and sends a number. `Out` can be anything, and has to be a `Value` only if it goes to a topic. All types
are the user's, with whatever bytes their `Value` writes.

*Why closures stay:* they are enough most of the time, and work for logic that cannot be merged. `merge` is what
the engine needs for sessions (W-3), for changes without the old value (S-19) and for A-32. *Why the state does
not implement the trait itself:* then `TopK { k: 10 }` had no place for its settings, and two aggregations could
not share a state.

**A-29** (planned) How the records are split must not matter: adding all of them gives the same state as adding
some, adding the others to an empty state, and merging both. `testing::check_aggregate(aggregation, inputs)`
tries all splits, and shows the shortest one that gives something else. If the order of records from different
partitions must not matter either, `check_any_order` tries that as well.

*Why it needs a test:* the compiler cannot see it, and a wrong `merge` gives numbers that are slightly wrong,
only sometimes. Averaging two averages is the usual mistake.

**A-30** (planned) `count()`, `sum(f)`, `avg(f)`, `min(f)`, `max(f)` and `largest(n, f)` are ready-made. They
use the same trait and nothing else, so the types of users can do all that these can. A sum that overflows is an
error of the record (A-20).

**A-31** (planned) `to(..).every(duration)` sends the newest value of each changed key at most that often, while
the state is still saved with every checkpoint. Which keys have not been sent yet is part of the checkpoint.
Otherwise a key that does not change again after a crash would stay outdated for good.

**A-32** (planned) If the key changes before an aggregation that can be merged, each task first adds up what it
has for a key, and sends that once per checkpoint. It stops doing so while it saves little, because most keys
come up only once. The result is the same, except for the order of records from different tasks, which M-6 does
not promise anyway.

**A-33** (planned) `table.top(store, n, by)` is the table of the `n` entries of a table with the highest `by`.
Each task ranks its own keys, and a single task ranks those lists. A list replaces the one before it from the
same task, so values may also shrink. It is right as soon as all tasks have caught up. While they have not, it
can mix different checkpoints. The top of a window with `closed()` is always exact, apart from records after
that.

*Why it is correct:* each key is in one task, with its complete value. An entry that is among the first `n` of
all is also among the first `n` of its task. This does not hold for counts that are incomplete, so it is not an
aggregation as in A-28.

**A-34** (planned) `dedupe_by(store, keep, |v| id)` drops a record if one with the same key and ID was there
within `keep`. Without it, two records in Kafka are two records.

## Errors

**A-20** (done) A record that cannot be decoded, or for which a function returns an error, is handled as the
topology says:

| `on_error` | What happens |
|---|---|
| `Retry` (default) | The task goes back to its last checkpoint and tries again. The partition does not move on, others do. Nothing gets lost |
| `Skip` | A warning with topic, partition and offset, then the next record |
| `DeadLetters(topic)` | The original record goes to that topic, with the headers `kstreams.error`, `kstreams.topic`, `kstreams.partition` and `kstreams.offset`, in the same transaction |

Checked by `api.rs::bad_records_can_be_skipped_or_put_aside`, `api.rs::bad_records_stop_the_task_by_default`.

**A-21** (done) With `Skip` and `DeadLetters`, what other branches of the topology did with the record stays. An
error in one use of a cloned stream also skips the uses after it.
Checked by `api.rs::an_error_does_not_undo_other_branches`.

## Tests

**A-22** (done) `TestDriver` runs a topology in memory, with one partition per topic. A record is completely
processed when `send` returns. Time begins at a fixed point, and each record comes a millisecond after the last
one, unless it brings its own time.
Checked by `api.rs::key_by_moves_records_to_a_new_key`.

**A-23** (done) `received(topic)` returns what is new since the last call. It takes a checkpoint first, so
tables have written their changes. `state(store, key)` returns the state of a key.
Checked by `api.rs::a_table_sends_once_per_checkpoint_or_every_change`,
`api.rs::key_by_moves_records_to_a_new_key`.

**A-24** (planned) `advance(duration)` lets time pass, as if nothing had arrived. So windows and alarms can be
tested without waiting.

**A-25** (planned) `restart()` drops everything that is not in a checkpoint and starts the tasks again. So a
test can check that the types of the state survive being written and read.

## Running

**A-26** (done) `App::new(topology, config).run()` runs until Ctrl-C or SIGTERM, then takes a last checkpoint.
`run_until` takes any other reason to stop.
Checked by `crash.rs::at_random`.

**A-27** (done) `Config::new(brokers, state)` is enough to start. All other settings are public fields with
defaults and documentation.
Checked by `app.rs`.
