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
