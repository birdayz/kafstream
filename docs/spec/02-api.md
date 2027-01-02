# 02 API

The best developer experience of any stream processing library is a goal in itself. Only correctness comes
before it. These principles decide in case of doubt:

1. **If you know `Iterator`, you know this.** Values move through the operators. A stream can
   yield owned values or record-scoped views (A-8).
2. **Your types, everywhere.** No wrappers, no serializers as arguments, no `Any`.
3. **What stays has a name and a type.** Topics and state outlive the process, so they are declared. Nothing
   else needs a name.
4. **Expensive things are visible.** `repartition` moves records through Kafka. Only `clone` copies values.
5. **Mistakes show up early:** in the compiler if possible, then at the start with the place in the code, and
   only then at runtime.
6. **Tests need nothing.** No Kafka, no containers, no sleeping.

macOS is a development platform for both `kafka-client` and `kafstream`. On Apple Silicon and Intel,
CI runs the library tests and examples natively and checks that applications can use the libraries
without the simulation's compiler flags. Neither a running broker nor Docker is required.

The Rust crate is `kafstream`. It re-exports the derive macros from `kafstream-derive`.

```rust
use kafstream::{Topic, Topology};

const ORDERS: Topic<(), Order> = Topic::new("orders");
const TOTALS: Topic<CustomerId, Totals> = Topic::new("totals");

fn topology() -> Topology {
    let t = Topology::new("order-totals");
    t.stream(ORDERS)
        .filter(|o| o.paid)
        .repartition("by-customer", |o| o.customer.clone())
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

**A-3** (done) Duplicate store or `repartition` names are an error at startup. The message has file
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

**A-6** (done) Keys with several parts sort like their parts, one after the other. Strings end with `00 01`,
with `00` escaped as `00 FF`; negative numbers come first. Proven by `Keys.lean::strings`,
`Keys.lean::signed_numbers`, `Keys.lean::pairs`, `Keys.lean::different`.
Checked by `key.rs::composite_keys_keep_their_order`.

*Why:* so a scan by prefix finds everything of a customer, and windows can be stored by time.

**A-7** (done) A record without a key cannot reach an operator with state. That is an error of the record
(A-20), and the message suggests `repartition`.
Checked by `api.rs::state_needs_a_key`.

## Values

**A-8** (done) Values are named protobuf messages of `prost` or `buffa`, types with `#[derive(Json)]` or `#[derive(Avro)]`
(G-16), strings, bytes, numbers and `bool`. Other formats implement `Value`.
Checked by `value.rs::formats`.

**Inferred Protobuf codecs.** For ordinary streams, topic tables and non-windowed
`aggregate` and `reduce`, generated Prost and Buffa messages are peers. A topology can use both
without owning the generated types. `Topic<K, V>`, `Store<K, V>`, `Stream` and `Table` do not name a
codec. Each serialization boundary infers the marker in `Value<C>` from the concrete value type.
A type with multiple applicable codecs requires disambiguation. The marker has no representation
in records or state. Both use the Protobuf full name, plain message bytes for state and the same
registry prefix handling on input. Interoperability means compatible messages, not identical
serialization order or unknown-field retention. Checked by `protobuf.rs::mixed_codecs`,
`protobuf.rs::join_across_codecs`, `protobuf.rs::reduce_and_read_with_the_other_runtime`,
`protobuf.rs::same_schema_and_framing` and `store.rs::protobuf_checkpoints_cross_runtimes`.

Checked by `borrowed.rs::project_and_aggregate_views`, `borrowed.rs::owned_reader_moves_the_string`,
`borrowed.rs::synchronous_process_keeps_only_the_total`, `borrowed.rs::suspended_processor_then_deferred_branch`,
`borrowed.rs::borrowed_repartition_resumes_over_original_bytes`, `borrowed.rs::borrowed_join_and_owning_boundaries`,
`borrowed.rs::dedupe_materializes_the_first_value` and
`borrowed.rs::invalid_utf8_in_an_unused_field_goes_to_dead_letters`.

The default marker preserves `Value` implementations and bounds, including Prost. A stream also
has an inferred read mode. `Topology::stream` selects it from the value codec. A Buffa input reads
as its generated eager view, borrowing directly from the unframed record; Prost and existing
`Value` implementations still read as owned values. `Topic::owned()` requests the owning reader
for a source, including messages generated without view support. The choice never changes the
schema. There is one DSL. An explicitly typed `Stream<'t, K, V>` denotes an owned stream; the
fourth type parameter is inferred on sources. Explicit method type arguments may need extra `_`s.

`filter`, `inspect`, `timestamp_by`, projections, stream-table joins, `aggregate` and synchronous
`process` can inspect borrowed fields. A projection or processor output must outlive the record;
state owns its contents. `Processor::In<'a>` is the family of input types for any record lifetime.
A queued processor retains the original payload, not a pointer into a temporary view. On resumption
it can reconstruct the view over those same bytes. This borrow may span a wait within that call,
not escape into state, output or another call. Owned input moves as before. Dropping queued work
must release its input, and resuming it must not repeat preceding user callbacks. Fan-out may
queue a later branch under the same rules. Bad inputs follow the existing record error policy;
never use lazy validation or treat a decoding failure as a tombstone. Registry framing is removed
once, not again on internal or resumed reads.

`Stream::into_owned` turns a view into the whole owned message, moving already owned values.
It preserves the record metadata and raw bytes. `reduce`, `records`, `map_async`, `aggregate_with`,
`split`, `dedupe_by`, window input and `Topic::with_key` use owned values. `merge` requires the same read mode;
use `into_owned` to combine a view stream with an owned stream. `repartition` keeps the read mode
on the new source. Tables keep owned state. Processor state (including `process`), window state,
`near`, `group_by` and external sinks still require the default `Value`, not `Value<Buffa>`.
Connector reflection is unchanged. The orders benchmark compares old and current Prost, owned
Buffa and borrowed Buffa on the same input with the same owned output.

For a compatible schema, assume each writer emits a representation of the logical value and each
reader accepts every such representation. Then changing the writer or reader independently for each
entry of a checkpoint must preserve the recovered keys and logical values, including deletes and
repeated writes. The legacy Prost writer and reader remain the same functions, not a transcode.
Proven by `Protobuf.lean::replayPreserves`, `Protobuf.lean::borrowedProjection`,
`Protobuf.lean::resumePreserves` and `Protobuf.lean::badInput`. These proofs assume codec laws;
the generated implementations are tested, not formally verified.

Benchmark the same `shop.v1.Order` input with unchanged Prost totals, and measure
borrowed projections separately from owned processing. A borrowed view cannot escape its input.

**A-9** (done) Strings and numbers look the same as from the Java serializers, not like protobuf wrappers.
Checked by `value.rs::formats`.

**A-10** (done) If a type is not a key or value, the compiler error says which derive is missing.
No test: looked at by hand.

## Streams

In the callback signatures below, `V` means the input of this step. On a borrowing stream that is
the record-scoped view, except for `records` and `Topic::with_key`, which use the owned type.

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
| `repartition(name)` | `Fn(&V) -> K2` | the same value | **new** | same |
| `records` | | `Record<K, V>` as the value | same | same |
| `values` | | the value of each `Record` | same | those of the `Record` |
| `process(store)` | `Fn(&mut State<S>, Record<K, V>, &mut SyncContext<W>) -> Result<()>` | any number | same | same |
| `to(topic)` | | ends the stream | | |
| `to(topic.with_key(f))` | `Fn(&V) -> K2` | the same | **new**, in the topic | |
| `for_each` | `Fn(V)` | ends the stream | | |

**A-11** (done) The table above. `merge` keeps the order within each stream, and there is no order between the
two before M-7 is built.
Checked by `topology.rs::merged_streams_share_their_state`, `Events.lean::exactly_once_sources`,
`api.rs::stateless_operators`, `api.rs::records_give_access_to_key_time_and_headers`,
`api.rs::process_has_state_and_any_number_of_results`.

**A-12** (done) `repartition(name, key)` assigns each record the key returned by `key`, writes it to
`<application>-<name>-repartition` and continues in another sub-topology. The name identifies the topic
across restarts. By default the topic has as many partitions as the source ([R-14](09-operations.md)).
Checked by `api.rs::repartition_moves_records_to_a_new_key`, `crash.rs::at_random_with_repartitioning`.

**A-53** (done) **`to` can write another key than that of the stream**: `to(TOPIC.with_key(|v| ..))`. It is the
same `to`, without a topic in between. The stream ends there, so no task needs all records of the new key. Two
things follow from the new keys. Several tasks write to each partition, so with exactly once the output waits
for the checkpoint (O-47, L-1). And records of a key are in order if they come from the same key of the stream,
and mixed with those of others. Tables do not have it: after a crash they would need all records of a key.
Checked by `api.rs::a_topic_can_have_another_key_than_the_stream`, `early.rs::output_with_other_keys_waits_too`,
`sim.rs::output_is_correct_after_any_faults`.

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
checkpoint. Other Kafka outputs are exactly once by default (see [08](08-outputs.md)). With
`Guarantee::AtLeastOnce`, ordinary results can repeat too (see [21](21-at-least-once.md)).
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

## Processors

The level below the operators, for state of any shape:

```rust
#[derive(Stores)]
struct Visitor {
    pages: State<u64>,
    seen: Map<Page, ()>,
}

struct NewPages {
    limit: u64,
}

impl Processor for NewPages {
    type Key = User;
    type In<'a> = Page;
    type Out = u64;
    type State = Visitor;

    async fn process(
        &self,
        visitor: &mut Visitor,
        visit: Record<User, Self::In<'_>>,
        cx: &mut Context<'_, u64>,
    ) -> Result<()> {
        if visitor.seen.get(&visit.value).await.is_none() {
            visitor.seen.put(&visit.value, ());
            let pages = visitor.pages.get_or_insert_default();
            *pages += 1;
            cx.send(*pages).await;
        }
        Ok(())
    }
}

visits.process_with(NewPages { limit: 10 }).to(PAGES);
```

**A-35** (done) A `Processor` is a type with four others: key, input, output and state. Its own fields are
settings and cannot be changed while it runs, because all tasks share it. `process` with a closure stays for a
single value of state. Errors are handled as in A-20.
Checked by `processors.rs::a_processor_has_values_maps_and_shared_state`,
`processors.rs::errors_of_a_processor_are_handled_like_others`.

**A-36** (done) `#[derive(Stores)]` makes a struct the state of a key. Its fields are `State<T>`, the same type
that closures get (A-16), and `Map<K, V>` (S-21). A function gets the state of the **current key** only. With
`#[store(per_partition)]`, a field is shared by all keys of the task, for a ranking or an index.
Checked by `processors.rs::a_processor_has_values_maps_and_shared_state`.

*Why not a store that takes any key:* the state of another key may be in another task. Kafka Streams returns
nothing then, and the result is silently wrong.

**A-42** (shelved) State that is shared by all keys of a task is a type of its own, next to that of the key:

```rust
#[derive(Shared)]
struct Buffer {
    waiting: Index<Timestamp, User, Event>,
    total: FixedPartitions<State<u64>>,
}

impl Processor for Batcher {
    type State = Cart;    // of the current key
    type Shared = Buffer; // of the partition, or () for none
    // ..
}
```

It replaces `#[store(per_partition)]` (A-36). A processor stays with state that can be moved to another number
of partitions ([14](14-repartitioning.md)) **unless it says that it does not want that**, and the compiler
checks it. A `State` or `Map` in there does not compile. The error names the two ways out, A-43 and A-44.

*Why a type and not an attribute:* a function that is not about a certain key, such as `on_tick` (T-14), then
has no state of a key that it could use by mistake.

**A-43** (shelved) `Index<O, K, V>` has entries in the order of `O`, and each of them belongs to a key. `K` has
to be the key of the processor, or it does not compile. `process` can change only those of the current key:
`put(&order, value)` takes no key. It can read all of them, and `on_tick` can also remove all of them. So the
index is divided like the state of the keys.

*What the compiler cannot see:* whether an index is complete. If it only keeps the ten best, the others are
gone, and after it is divided there are fewer than ten. The documentation says so.

**A-44** (shelved) `FixedPartitions<T>`, with a `State` or a `Map`, is the way out for everything else, such as
one counter for all keys. The number of partitions can then never be changed without giving up this state. The
name says what it costs, and is easy to search for.

## Waiting for other services

**A-52** (done) **Sync functions compute, async functions wait.** `map`, `filter`, `aggregate`, `process` with a
closure and all others take normal functions. A `process` closure gets a `SyncContext` and sends without
waiting. A `Processor` gets a `Context` and awaits reads and sends (A-37). Every value that flows through a
stream has to be `Send`, because the task can move between threads (F-9). For calls to other services there is
`map_async`:

```rust
orders
    // Up to 50 calls at once for each task. Each call gets a clone of the client.
    .map_async(50, fraud, async |fraud, order: Order| {
        let risk = fraud.check(&order).await?;
        Ok((order, risk))
    })
    .process_with(FraudCheck)
```

- The results go on in the order of the records, with their key, time and headers.
- **Calls are part of their slice** (A-51). At its end, all of them are done and their results are processed. So
  a checkpoint covers a record only with its result, and there is nothing to remember about calls. The same goes
  for a tick: what came before it is finished first.
- A slice has at least four times as many records as calls that can be open, or only as many if that would take
  more than a second. At its end, some places are empty while the last calls are open.
- A call that fails or does not answer is repeated for up to `Config::call_timeout`, 30 s, with a third of it
  for each attempt. Then the error policy of the record applies (A-20). After a tick or a held-back result such
  as `closed()`, the task fails instead (T-14, W-7), also on an error after the answer. An error that will not
  go away should be returned as a value, such as `Ok(None)`: then it is not repeated, and the next step can
  decide.
- **After an error or a crash, a call can happen again for the same record.** The result still counts once, but
  the answer may be another one. So it is for questions. What changes something in another system belongs in a
  sink ([08](08-outputs.md)).
- A task that is asked to stop waits up to 5 s for open calls. After that, the next owner asks again.
- A library that blocks needs nothing from us: `tokio::task::spawn_blocking` in the async function.
- The compiler error for an async function in `map` names `map_async`.
- In the `TestDriver`, the functions really run, and an error is not repeated.

Checked by `calls.rs::results_are_in_order_and_not_too_many_calls_are_open`,
`calls.rs::calls_are_repeated_until_time_is_up`, `calls.rs::results_go_on_with_their_key_and_state`,
`calls.rs::a_call_that_fails_is_an_error_of_its_record`, `functions.rs::a_skipped_change_does_not_skip_a_close`,
`task.rs::slices_have_several_rounds_of_calls`, `sim.rs::output_is_correct_after_any_faults` and
`sim.rs::a_checkpoint_with_open_calls_is_found`.

*Why the client is an argument:* an async closure that captures it does not promise that its future can move
between threads, and stable Rust has no way to ask for that. As an argument it works, and nobody has to write
`let client = client.clone()`.

*Why not async functions everywhere:* most steps only compute. `Iterator` and the streams of `futures` do it the
same way: `map` takes a normal function, and what waits has another name. It would not help against code that
blocks either, because that blocks a thread in an async function too.

*Why no calls across slices:* they would keep all places busy. But then a checkpoint would have to wait for
them, or remember them. If the end of slices ever costs too much, that is the way to go.

## Many records at once

The engine works in chunks already: it reads, decodes and loads state for many records together. These rules let
user code do the same, where a call costs more than what it does for one record: a request to another service, a
model, or a computation over columns.

**A-45** (shelved) A `BatchProcessor` gets what is there, up to a number of records that it chooses. **It never
waits for more**, so it adds no latency, and batches get larger under load. It sees all records of the batch at
once, and then the state of each key that is in it:

```rust
fn process(&self, batch: &mut Batch<Self>) -> Result<()> {
    let scores = self.model.run(batch.records().map(|r| &r.value))?;
    batch.each_key(|mut group| {
        // group.key, group.state, group.records, and group.send(..)
    })
}
```

State and output belong to the key of the group. So this stays with state that can be moved (A-42), although the
computation is over all keys. Everything else is as for a `Processor`: state that is missing (A-37), shared
state, alarms.

**A-46** (shelved) Where a batch ends is chance: it depends on load, crashes and partitions. So the result must
not depend on it. `testing::check_batches(processor, records)` tries different cuts and shows one that gives
something else. The simulation cuts at random.

**A-47** (shelved) If a batch fails, its records are processed one by one, so that `Skip` and `DeadLetters`
(A-20) only take the one that is to blame.

**A-48** (shelved) `map_async` (A-52) for whole batches: `async |batch| ..` asks another service for many
records at once, if it has such a request.

**A-49** (shelved) A processor can ask another service in the middle of a function: `cx.lookup(&self.devices,
&id).await?`. It waits like a read of the state (A-37), and the questions of functions for other keys go out
meanwhile (F-6). The service is a type of the user:

```rust
trait Lookup {
    type Key: Key;
    type Value: Clone;
    async fn load(&self, keys: &[Self::Key]) -> Result<Vec<Option<Self::Value>>>;
}
```

Answers are kept in memory for as long as the user says, and at least until the record is done. A question that
fails is tried again, and then is an error of the record (A-20). The wait is limited, because a transaction may
be open.

The result still counts once. But a replay may get other answers. If that matters, the answer has to be saved in
the state, or the other data has to come through a topic and a join ([07](07-joins.md)).

**A-50** (shelved) `record.id()` is the topic, partition and offset of a record. It is the same whenever the
record is processed again, so a service can use it to recognize a request that it has seen.

**A-51** (done) **Slices.** What Kafka returns is processed in slices, and between two of them the task can take
a checkpoint, or stop. The engine measures how long the functions take and chooses the size, such that a slice
takes about 100 ms. So fast code gets thousands of records at once, and slow code a few. Count timers and other
user futures, also with several keys in flight. Subtract only the time the task is waiting for state (`state` in
X-9), once even if several reads overlap. Waiting for output counts towards the slice: it can depend on the
speed of another callback. With `map_async`, use the whole elapsed time and the minimum number of calls in A-52
instead. The first slice of a task has at most 64 records. On a local retry, take one record at a time until the
first successful state checkpoint and start that checkpoint as soon as there is progress. Do not add a
continuation-only tick round before it. Otherwise a slow slice or too much output can expire the same
transaction on every try. All inseparable work for a record or a time advance (including due ticks), sending its
output and committing must together fit the transaction timeout.

The same measure will limit the batches of sinks (O-27).
Checked by `sim.rs::slow_code_still_takes_checkpoints`, `task.rs::slices_take_about_the_same_time`,
`functions.rs::one_slow_key_keeps_slices_small`, `functions.rs::retry_after_expiring_the_first_slice`,
`functions.rs::retry_commits_a_prefix_of_confirmed_output`,
`functions.rs::retry_commits_before_the_next_tick_portion`, `state.rs::a_pending_read_keeps_its_label`.

*Why:* a chunk can have thousands of records. With code that needs 50 ms for each, there would be minutes
without a checkpoint, all of that would be done again after a crash, and a transaction can time out meanwhile.
It would not go on forever, though: the simulation has tried.

*What for collecting over time:* a batch ends with the chunk. Who wants to collect for ten seconds needs state
of the partition for it (A-36) and a tick (T-14).

**A-41** (shelved) At most one field is an `Alarm` (T-9), and `on_alarm` is another method of the processor.
This needs the time of the task (T-1).

**A-37** (done) Reading state is an `await`: `map.get(&key).await`. If the entry is in memory, it goes on at
once, and otherwise it is loaded. The function runs once. Other keys can go on meanwhile in a slice with missing
state (F-6). All about it is in [22](22-functions.md).
Checked by `functions.rs::functions_run_once_also_if_their_state_is_not_in_memory`,
`store.rs::is_like_a_map_that_is_always_in_memory`, `range.rs::ranges_are_like_those_of_a_plain_map`,
`sim.rs::output_is_correct_after_any_faults`, `sim.rs::state_that_is_missing_without_a_word_is_found`.

*Why:* a function that names its keys in advance cannot use what the state says about them. Before, there was no
`await`, and the function was called again when the entry was there.

**A-38** (planned) All operators with state, such as `count`, windows, joins, `top` and `dedupe_by`, are built
with `Processor` and `Stores`, and use nothing that is not public. They must not get slower by that (P-1).

*Why:* what our operators cannot do with it, users could not do either.

## Several outputs

```rust
#[derive(Split)]
enum Checked {
    Valid(Order),
    Fraud(Alert),
    Broken(String),
}

let CheckedStreams { valid, fraud, broken } = orders.process_with(CheckOrders).split();
valid.to(VALID);
fraud.to(ALERTS);
broken.ignore();
```

**A-39** (done) A step with several outputs sends an enum. `#[derive(Split)]` makes a struct with one stream per
case, and `split()` gives each value to exactly one of them, without cloning it. It works for any stream of such
an enum, so also after `map`. Key, time and headers stay. The order within an output is kept, and there is none
between two.
Checked by `processors.rs::a_processor_has_values_maps_and_shared_state`, `split.rs`.

*Why not a name or a tag as the target:* a wrong name or type is then found when the code runs, if at all. Here
the compiler finds both, and a new case that nobody handles is an error. The step says what it has found, and
the topology where that goes.

**A-40** (done) **Every stream ends somewhere**, in an output, a store or `for_each`, or is dropped on purpose
with `ignore()`. Otherwise the application does not start, and the error names the stream and its place in the
code. The `TestDriver` checks the same, so every test finds it, whether or not a record goes there.
Checked by `processors.rs::every_stream_has_to_end_somewhere`.

*Why at the start:* the compiler can only warn about values that are not used (A-14), and says nothing if one
field of a struct is forgotten.

## Own aggregations

**A-28** (done) An aggregation that is used more than once, or has settings of its own, is a type:

```rust
trait Aggregate<In> {
    /// What is kept for each key.
    type State: Value + Default;
    /// What comes out.
    type Out;
    fn add(&self, state: &mut Self::State, input: In) -> Result<()>;
    /// Joins the state with that of later records.
    fn merge(&self, state: &mut Self::State, later: Self::State) -> Result<()>;
    fn result(&self, state: &Self::State) -> Self::Out;
}
```

`aggregate_with(store, aggregation)` uses it. State and result are different types, so an average keeps sum and
count, and sends a number. `Out` can be anything, and has to be a `Value` only if it goes to a topic. All types
are the user's, with whatever bytes their `Value` writes. Errors follow A-20, including its exceptions for ticks
and held-back results. When an error of the first record of a key is skipped, the key gets no state. Otherwise
skipping leaves the state as `add` left it.
Checked by `aggregates.rs::the_result_can_be_something_else_than_the_state`.

*Why closures stay:* they are enough most of the time, and work for logic that cannot be merged. `merge` is what
the engine needs for sessions (W-3), for changes without the old value (S-19) and for A-32. *Why the state does
not implement the trait itself:* then `TopK { k: 10 }` had no place for its settings, and two aggregations could
not share a state.

**A-29** (done) How the records are split must not matter: adding all of them gives the same state as adding
some, adding the others to an empty state, and merging both. `testing::check_aggregate(aggregation, inputs)`
tries all splits, and shows the shortest one that gives something else. If the order of records from different
partitions must not matter either, `check_any_order` tries that of any two and any three of them. Both compare
the encoded state, so use numbers that are not rounded. Proven by `Windows.lean::any_split`.
Checked by `aggregates.rs::a_wrong_merge_is_shown_with_the_shortest_example`,
`aggregates.rs::an_order_that_matters_is_shown`.

*Why it needs a test:* the compiler cannot see it, and a wrong `merge` gives numbers that are slightly wrong,
only sometimes. Averaging two averages is the usual mistake.

**A-30** (done) `count()`, `sum(f)`, `avg(f)`, `min(f)`, `max(f)` and `largest(n, f)` are ready-made. They use
the same trait and nothing else, so the types of users can do all that these can. A sum that overflows fails
like any other `add` (A-20).
Checked by `aggregates.rs::the_ready_made_ones_can_be_split_and_have_no_order`,
`aggregates.rs::a_sum_that_is_too_large_is_an_error_of_the_record`.

**A-31** (done) `to(..).every(duration)` and `to_sink(..).every(duration)` send the newest value of each changed
key at most that often, while the state is still saved with every checkpoint. All that has changed is sent
whenever the time of the task passes a multiple of the duration (T-14), 1000 keys at a time (W-10). Which keys
have not been sent yet is part of the checkpoint, in the store `<name>.topic.notes` or `<name>.sink.notes`.
Otherwise a key that does not change again after a crash would stay outdated for good.

It also works for joined tables (J-7) and for windows, whose last value is sent before they are deleted (W-9).
It does not for sessions: each record changes their key, and the application does not start. Unlike J-8, a key
that comes and goes between two times may be deleted although it was never sent. Proven by
`Later.lean::nothing_stays_outdated`.
Checked by `every.rs::the_newest_values_are_sent_at_most_that_often`, `every.rs::windows_send_their_last_value`,
`every.rs::not_for_sessions`, `sim.rs::output_is_correct_after_any_faults`.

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

**A-34** (done) `dedupe_by(store, keep, |v| id)` drops a record if one with the same key and ID was there within
`keep`. Without it, two records in Kafka are two records. The first one stays. `keep` counts from its own time,
or from that of the task if it was further already. (A task's time is zero until it knows something about each
of its topics, T-1.) IDs are any type that can be a key. They are forgotten 1000 at a time, as in W-10, which
makes no difference to what passes. Proven by `Dedupe.lean::forgetting_changes_nothing`,
`Dedupe.lean::far_apart`.
Checked by `dedupe.rs::the_first_one_stays`, `dedupe.rs::ids_are_not_too_old_when_the_time_begins`,
`sim.rs::output_is_correct_after_any_faults`.

## Errors

**A-20** (done) A record that cannot be decoded, or for which a function returns an error, is handled as the
topology says:

| `on_error` | What happens |
|---|---|
| `Retry` (default) | The task goes back to its last checkpoint and tries again. The partition does not move on, others do. Nothing gets lost |
| `Skip` | A warning with topic, partition and offset, then the next record |
| `DeadLetters(topic)` | The original record goes to that topic, with the headers `kstreams.error`, `kstreams.topic`, `kstreams.partition` and `kstreams.offset`, in the same transaction by default (L-1) |

This policy only applies to errors of an input record. A tick (T-14) or a held-back result such as a closed
window (W-7) can be due when a record arrives, but skipping that record cannot fix the error. A failure
processing such a result restarts the task, including a failed `map_async` call or an error after its answer
(A-52). A cancelled send also fails the attempt (F-4).
Checked by `api.rs::bad_records_can_be_skipped_or_put_aside`, `api.rs::bad_records_stop_the_task_by_default`,
`ticks.rs::a_tick_error_is_not_a_bad_record`, `functions.rs::a_skipped_change_does_not_skip_a_close` and
`functions.rs::a_cancelled_change_cannot_be_skipped`.

**A-21** (done) With `Skip` and `DeadLetters`, what other branches of the topology did with the record stays. An
error in one use of a cloned stream also skips the uses after it.
Checked by `api.rs::an_error_does_not_undo_other_branches`, `processors.rs::later_uses_wait_for_the_processor`.

## Tests

**A-22** (done) `TestDriver` runs a topology in memory, with one partition per topic. A record is completely
processed when `send` returns, even if a function yields and the test itself runs on a single Tokio thread
(H-8). Time begins at a fixed point, and each record comes a millisecond after the last one, unless it brings
its own time.
Checked by `api.rs::repartition_moves_records_to_a_new_key`, `processors.rs::the_driver_can_wait_for_a_yield`.

**A-23** (done) `received(topic)` returns what is new since the last call. It takes a checkpoint first, so
tables have written their changes. `state(store, key)` returns the state of a key.
Checked by `api.rs::a_table_sends_once_per_checkpoint_or_every_change`,
`api.rs::repartition_moves_records_to_a_new_key`.

**A-24** (done) `advance(duration)` lets time pass without input. Set the starting clock with `TestDriver::at`
and the allowed delay with `idle_after` (T-8).
Checked by `time.rs::a_written_topic_waits_for_the_commit_and_the_last_record`.

**A-25** (planned) `restart()` drops everything that is not in a checkpoint and starts the tasks again. So a
test can check that the types of the state survive being written and read.

## Running

**A-26** (done) `App::new(topology, config).run()` runs until Ctrl-C or SIGTERM, then takes a last checkpoint.
`run_until` takes any other reason to stop.
Checked by `crash.rs::at_random`.

**A-27** (done) `Config::new(brokers, state)` is enough to start. All other settings are public fields with
defaults and documentation.
Checked by `app.rs`.
