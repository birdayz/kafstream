# Proofs

The checkpoint protocol, the topology and an example application, modelled and proven in Lean 4. No
Mathlib.

```sh
cd proofs && lake build
```

If that succeeds, all proofs are complete: `Check.lean` fails to build if a main theorem depends on anything
but the axioms of Lean itself.

## The model

**A task** (`Protocol.lean`) has any number of owners at the same time: instances that are dead, that hang and
may continue at any moment, or that just take over. Each step is atomic, and between two steps anything can
happen, including crashes.

| Step | Code |
|---|---|
| `openDb` | `TaskDb::open` |
| `initProducer`, `readOffset` | `claim` in `task.rs`, while the database is opened |
| `recover` | `Replay::init` in `replay.rs` |
| `process` | `Task::process`, one record at a time |
| `start` | `Task::start_checkpoint` |
| `stage` | `TaskDb::stage` |
| `commit` | the Kafka transaction with the offsets |
| `finish` | `TaskDb::apply` and `Task::checkpoint_done` |
| `flush` | SlateDB makes writes durable whenever it wants |
| `crash` | also errors and clean ends |

**A topology** (`Network.lean`) has any number of tasks, each with the whole protocol. They read and write
partitions of topics, and their steps are mixed in any order while new input arrives. There must not be a
cycle, which the library checks at startup (`check_order` in `app.rs`).

**The log** (`Wal.lean`) is a model of its own, for how the changes of a checkpoint get into the database. In
`Protocol.lean` they are written there before the commit, and are dropped if it does not come. The code did that before
there was a log. Now `stage` writes to the log, `publish` does not exist any more, and what `recover` does happens
in `TaskDb::open`.

## What is proven

For a task, in every state that can be reached (`Task.lean`):

| Theorem | Meaning |
|---|---|
| `exactly_once` | The committed output is that of the first `offset` records, each one once and in order |
| `takeover` | A new owner always finds the state that belongs to the committed offset. Recovery never fails |
| `owner_state` | The owner that can still write works with the right state |
| `reader` | Others see the state of the last committed checkpoint, or of the one before it |
| `evicted_entries_come_back` | Dropping an unchanged entry from memory is safe |
| `way_forward` | There is no dead end: a new owner can always process the rest |
| `other_order_loses_state` | Taking the producer before opening the database loses state. We had this bug |

For the log that all tasks of an instance share (`Wal.lean`), with any number of owners, and objects that are deleted:

| Theorem | Meaning |
|---|---|
| `takeover` | A new owner finds exactly what was committed last, and no object that it needs is missing |
| `tables_are_committed` | The files of the database only ever have committed state |
| `works_with_the_right_state`, `commits_stay` | Whoever can commit has the state of the last commit, and no commit is ever taken back |
| `way_forward` | There is no dead end: anybody can take over at any time |
| `reader`, `tables_first_has_a_gap` | Who only reads finds each committed checkpoint up to what Kafka has said, if it asks Kafka before it opens the files |
| `forgetting_early_loses_state` | A commit must not leave out what SlateDB only has in memory |
| `deleting_what_is_named_loses_state` | An object that a commit names must stay, however old it is |

For a task that chooses what comes next, such as one with several sources (`Events.lean`):

| Theorem | Meaning |
|---|---|
| `exactly_once`, `takeover`, `way_forward` | As above, for any sequence of allowed events. After a crash it may be another one |
| `exactly_once_sources` | From each source, the first records up to the committed offset are processed, once and in order |
| `any_source_can_go_on` | No source has to wait for another |

For another number of partitions while the application runs (`Repartition.lean`), with any number of old and new
partitions, tasks and topics:

| Theorem | Meaning |
|---|---|
| `exactly_once` | At any moment, the state of a key has the first records that each writer has sent for it, once and in order |
| `one_task_per_key` | When the new task of a key has started, the old one is completely done |
| `cancelled_changes_nothing` | After a cancellation, no writer has switched, and the new topics are empty |
| `way_forward` | Once the switch has begun, it can always be completed, also after the old state is deleted |
| `other_order_loses_records` | Asking for the end of a partition before looking at the writers loses records |
| `copy_in_advance` | The state can be copied while the old task still changes it |

It takes from the other proofs that a single task is exactly-once. It assumes that the writing tasks stay the same
meanwhile (N-3), and V-A2.

For one assignment decision (`Assignment.lean`):

| Theorem | Meaning |
|---|---|
| `exact_coverage` | An accepted plan assigns each task exactly once to a group member |
| `reuse` | A static restart can reuse a cached plan only with a matching strategy and settings |
| `weighted_step` | Placing the next task on a least-loaded member keeps the load spread within the largest task weight |

For who works on a task while the group changes its mind (`Ownership.lean`):

| Theorem | Meaning |
|---|---|
| `fight_ends` | After the last decision, there is a limited number of takeovers |
| `right_one_wins` | When nothing can happen any more, the instance that the group has chosen has the task |
| `never_abandoned` | From the first takeover on, somebody always has the task |
| `stubborn_ones_fight_forever` | Without asking the group before trying again, two instances can go on forever |

For parking a key whose record cannot be processed (`Parking.lean`):

| Theorem | Meaning |
|---|---|
| `in_order` | For each key, the first of its records are processed, in their order, and the others are still there |
| `nobody_waits_for_others` | The task can always read all of its input, and complete each key whose own records are fine, however many others are stuck |
| `careless_changes_the_order` | Processing a record while an older one of its key is parked turns their order round |

For exactly-once into another system (`Sink.lean`), with any number of owners that write at any time and never know
whether it has worked:

| Theorem | Meaning |
|---|---|
| `exactly_once` | The other system has the rows of the first checkpoints, once and in order, and its number says how many |
| `way_forward` | One write is always enough to catch up |
| `careless_writes_twice` | Without comparing the number, rows are written twice |

A producer that sends batches again, while requests and answers get lost, arrive late or twice, and leaders move
(`Resend.lean`):

| Theorem | Meaning |
|---|---|
| `in_order` | No batch is in the partition twice, and none out of order |
| `complete` | When everything is acknowledged, exactly that is there |
| `late_copies_do_nothing` | A copy that arrives after that changes nothing, so none gets into the next transaction |
| `recognized`, `way_forward` | With at most 5 batches on their way, the broker never refuses one that it has, and everything gets acknowledged |
| `six_are_too_many` | With 6, it can refuse one forever |
| `accepted_is_right` | With a new epoch after a lost request, what a coordinator accepts belongs to the open transaction |
| `same_epoch_is_wrong` | With the same epoch, an old "commit" can end the next transaction |

What an owner may use of the database, for its state or to send it, if others can take over at any time and it only
gets to know later (`Outbox.lean`):

| Theorem | Meaning |
|---|---|
| `sends_what_is_committed` | If the owner has written to its database after it asked Kafka, what it has is what was committed, for each checkpoint |
| `unchecked_sends_what_has_failed` | Without that, it can have the state and output of an attempt that has failed. The simulation has found this |

For a table that many tasks write to, with one commit for all of them (`SharedSink.lean`), such as Iceberg:

| Theorem | Meaning |
|---|---|
| `each_task_alone`, `exactly_once` | A common commit is as good as one for each task, so the table has the checkpoints of each task once and in order |
| `right_index` | What commits has used the index that fits to the table, also if it comes from an old owner |
| `index_follows` | The index is where the table is, or one saved attempt behind, whatever crashes |
| `one_row_per_key`, `newest_values` | With upserts, the table has one row per key with the newest value, also after files were merged |
| `same_base` | Changes by other programs are noticed |
| `careless_writes_twice`, `hasty_loses_the_index` | What happens if the catalog does not compare the version, or if an owner forgets an attempt too early |

For the stores of a task, when versions of an application come and go (`Stores.lean`):

| Theorem | Meaning |
|---|---|
| `own_data` | No store ever sees data of another one |
| `complete_since_added` | A store has all records since it was added |
| `nothing_lost` | A version that has processed nothing has not destroyed anything |

For time and joins:

| Theorem | Meaning |
|---|---|
| `Time.lean`: `not_late_because_of_others` | A record does not become late because another partition is faster (T-4) |
| `Time.lean`: `not_late_because_of_quiet` | A quiet topic makes nothing late, even if the task hangs (T-3) |
| `TaskTime.lean`: `outside_source`, `written_source` | No other source can make the record late by advancing the minimum |
| `TaskTime.lean`: `committed_time` | Committed time never goes back, also through takeover and time-only commits |
| `TaskTime.lean`: `quiet_offer`, `quiet_chain` | After the last record, a lower bound from outside can pass through any number of layers |
| `Join.lean`: `complete` | A join of streams loses no pair by forgetting old records (J-10) |
| `Join.lean`: `alone_once` | Each record without a partner is sent once, when it is certain that none will come (J-11) |
| `TableJoin.lean`: `shows_both_sides` | The table of two tables is the function of both, although it has no state of its own (J-7, J-8) |

For systems that only take items (`LooseSink.lean`):

| Theorem | Meaning |
|---|---|
| `at_least_once` | Whatever is not sent again has arrived (O-24) |
| `same_id_same_item` | An ID always stands for the same item, so ignoring known ones gives each item once |
| `last_value_wins` | A database that compares versions ends up with the last value of each key |

For at least once, where results do not wait for a commit (`AtLeastOnce.lean`), with any number of steps after each other:

| Theorem | Meaning |
|---|---|
| `nothing_lost` | Every committed result is in its topic, and they are in the right order there (L-1) |
| `last_value_is_right` | The last record of a key is never an old one, whatever has crashed |
| `same_records` | In the end, each topic has the records that it has to have, and no others. Only how often is not known |
| `can_finish` | There is no dead end: everything can always be processed and committed |
| `totals_can_be_too_high` | A sum behind another step can count a record twice, and stays so |
| `too_early_commit_loses` | A commit that does not wait for the results can lose them |

And for how its owners see to it that only one of them sends (`Lease.lean`):

| Theorem | Meaning |
|---|---|
| `one_at_a_time` | At any moment, only one owner may send results (L-4) |
| `bounded_append`, `bounded_wait`, `no_late_value` | Even with the clock error and delay of V-A11, a late append cannot follow the next owner |
| `in_blocks` | Nothing of an old owner comes after something of a newer one |
| `can_begin` | A new owner can always begin, after a fixed time at the latest |
| `impatient_ones_overlap` | Without the wait, two of them send at the same time |
| `stopping_before_the_begin_says_nothing` | Whoever has not begun yet must not say that nobody sends |

For the encoding of keys (`Keys.lean`) and for the client (`Aborted.lean`):

| Theorem | Meaning |
|---|---|
| `strings`, `signed_numbers`, `pairs` | Each kind of part keeps its order in bytes, and so do several parts (A-6) |
| `different` | Different keys have different encodings, and none is the beginning of another one |
| `exactly_the_committed` | A record is left out exactly if its transaction was aborted, wherever a fetch begins (K-2) |

For the order of several sources (`Merge.lean`):

| Theorem | Meaning |
|---|---|
| `in_order` | What is available together is processed in the order of the times (T-6) |
| `each_source_in_its_order` | The order within a source never changes, and nothing gets lost |
| `can_go_on`, `nobody_waits_forever` | There is always a next record, and each one has its turn after those that are not later |

For windows (`Windows.lean`):

| Theorem | Meaning |
|---|---|
| `closed_once` | A window has one result at most, with exactly the records that came in time (W-7) |
| `table_is_complete` | The table has every record that was not too late, also after the window is deleted (W-5, W-9) |
| `not_deleted_early` | The state of a window stays as long as it accepts records |
| `rounds_do_not_matter` | It makes no difference in how many steps windows are closed and deleted, and what comes in between (W-10) |
| `results_are_never_late` | Steps behind `closed` never see a time after that of a result that is still to come (W-15) |
| `together`, `any_order` | Which records are in a session does not depend on their order (W-3) |
| `bounds_are_enough` | The first and the last time of a session tell which records belong to it |
| `in_one_result` | Each record that came in time is in the result of one session (W-16) |
| `Dedupe.lean`: `forgetting_changes_nothing`, `far_apart` | Which records pass does not depend on when IDs are forgotten, and two with the same ID are at least `keep` apart (A-34) |
| `Early.lean`: `markers_tell_everything` | A reader that looks at the markers knows what is committed and what the newest owner has written since, whoever else still tries to write (O-45) |
| `Early.lean`: `last_value_is_right` | A reader that does not has exactly the committed value of each key after every commit, because a new owner repairs what was taken back (O-46) |
| `Early.lean`: `without_repair_it_stays_wrong` | Without the repair, a value that never counted can stay in the topic |
| `Early.lean`: `without_fencing_it_stays_wrong` | Without a transaction, an old owner can write last |
| `Groups.lean`: `group_is_its_members` | A group has the values that its keys have now, each once, and nothing is taken back that is not there (W-14) |
| `Groups.lean`: `skipping_is_wrong` | If an error in a group is skipped, the group stays wrong |
| `Later.lean`: `nothing_stays_outdated` | With `every(..)`, the newest value is written each time that it is due, and once at most (A-31) |
| `any_split` | An aggregation that can be split gives the same result, however it was split (A-29) |

For a topology (`Network.lean`):

| Theorem | Meaning |
|---|---|
| `channel_content`, `channel_order` | Between tasks nothing gets lost or duplicated, and the records of a task keep their order |
| `can_drain` | There is no dead end: the tasks can always finish everything |
| `drained_content` | In the end each topic has the records that it has to have, however the tasks ran and crashed |

For aggregations (`Aggregate.lean`, `Changelog.lean`):

| Theorem | Meaning |
|---|---|
| `key_has_one_partition` | With the same partitioner everywhere, one task sees all records of a key |
| `totals_correct` | In the end the state has the total of each key |
| `output_is_changelog` | The output, read as a table, is the state, for both kinds of `Emit` |
| `results_correct` | In the end the output topic, read as a table, has the total of each key |

And all together for `filter`, `rekey`, `aggregate`, `to` with any number of partitions (`Example.lean`):

| Theorem | Meaning |
|---|---|
| `app_correct` | When everything is processed, the results are what a simple loop over the input computes |
| `app_can_finish` | From every state, the application can get there |

## What is assumed

- Kafka commits output, offset and checkpoint number of a transaction together or not at all, and only for
  the newest producer of a transactional ID. It does not lose or change committed records.
- SlateDB lets only the newest writer make anything durable, and writes become durable in order.
- Processors are deterministic: state and output depend on the old state and the record only, not on time or
  random numbers.
- For the totals, the order of the records of a key must not matter, like for sums, counts and maxima.
  Records of different tasks are mixed in a topic in any order.

## What is not covered

- **The Rust code.** This is a proof about a model that was written by hand to match the code. What connects
  them is `crates/kafstream/src/protocol.rs`, which runs the same steps in random order against the real
  database, and the tests that kill instances.
- That work gets done in time. Proven is that it is always possible, not that it always happens.
- That a task with several sources knows what is available. This is up to Kafka and to our client.
- Several aggregations in a row, where the second one uses results of the first. For those, each task
  processes exactly once, but `drained_content` does not say what the final result is.
- The Iceberg sink, although it uses the same protocol, and the Kafka client except for how it sends
  batches again.
