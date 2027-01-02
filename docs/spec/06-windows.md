# 06 Windows

```rust
const VIEWS: Topic<Windowed<Page>, u64> = Topic::new("views-per-minute");

clicks
    .window(Tumbling::new(Duration::from_mins(1)))
    .count("views")
    .closed()
    .to(VIEWS);
```

There is a complete example in `crates/kafstream/examples/page_views.rs`.

## Kinds

| Window | Which ones a record belongs to |
|---|---|
| `Tumbling::new(size)` | One. They start at multiples of `size` since 1970 in UTC, plus an optional `offset` |
| `Hopping::new(size, every)` | All that contain it, `size / every` on average |
| `Session::new(gap)` | One per key and burst of activity: it ends when nothing happens for `gap` |
| `Calendar::daily(zone)`, `weekly`, `monthly` | One, from midnight to midnight in that time zone. A day can have 23 or 25 hours, and weeks begin on Monday |

**W-1** (done) The table above. The start belongs to a window, the end does not. A session ends `gap` after its
last record, so two records are in one session if less than `gap` is between them, or if others in between
connect them. The rules of all time zones are part of the program, so they are the same on every machine. If a
day has no midnight, it begins with its first moment. Rejected at the start: sizes that are not a positive
number of whole milliseconds, an `every` that is longer than the size, and unknown zones.

Checked by `windows.rs::the_start_belongs_to_a_window_and_the_end_does_not`,
`windows.rs::windows_that_overlap_each_have_the_record`,
`windows.rs::days_begin_at_midnight_where_the_user_lives`, `windows.rs::wrong_windows_are_rejected_at_startup`,
`windows.rs::windows_do_what_the_rules_say`.

**W-2** (done) `count`, `reduce`, `aggregate` and `aggregate_with` work as without windows, for each key and
window. The key of the result is `Windowed<K>`, with `key()`, `start()` and `end()`. In a table of a database
these are the columns of the key, `window_start` and `window_end`.

Checked by `page_views.rs::each_kind_of_window`, `windows.rs::windows_do_what_the_rules_say`,
`columns.rs::a_window_is_part_of_the_key`.

**W-3** (done) A record that connects two sessions merges them, with `merge` of the aggregation (A-28). `count`,
`reduce` and the ready-made ones have it. `aggregate` with a closure does not, so it takes a second function for
sessions, `Fn(&mut A, A)`. The state of the earlier session comes first, and the record is added after that. If
the merge is an error, both stay as they were. Which records are together does not depend on their order.

The bounds of a session change as it grows, and with them the key of its result. So `to(..)` and `to_sink(..)`
delete the result with the old bounds, together with writing the new one.

Proven by `Windows.lean::together`, `Windows.lean::any_order`, `Windows.lean::bounds_are_enough`.
Checked by `windows.rs::sessions_do_what_the_rules_say`, `sim.rs::output_is_correct_after_any_faults`.

**W-4** (done) Records with a `Windowed<K>` go to the partition of `K` alone. So all windows of a key are in one
partition, in order, and can be joined with other data of the key. In Kafka the key is that of `K`, then the
start and the end in milliseconds with 8 bytes each. `without_window()` goes on with `K`, without a topic in
between.

Checked by `windows.rs::windows_of_a_key_are_in_its_partition`.

## Results and late records

Two questions are apart here, which others mix up: when somebody sees a result, and how long it can still be
corrected.

```text
14:00 - 15:00   the value changes, and is sent with every checkpoint that changed it
15:01           closed() sends its one value
18:30           three late records: the table is corrected, closed() stays as it was
7 days later    the state is deleted
```

**W-5** (done) A window accepts records until the time of the task has reached its end plus `keep`, which is **7
days** unless `.keep(..)` says otherwise. Until then, a late record is a change like any other. For a session,
its end is that of the session which the record joins.

*Why so long:* the state is in object storage, where a hundred million small entries cost cents a month. And the
more records are accepted, the less a result depends on the order in which partitions are read. In Kafka Streams
the same state is on local disks and in a topic, so people keep it short.

Proven by `Windows.lean::table_is_complete`.
Checked by `windows.rs::late_records_correct_the_table_but_not_the_closed_result`,
`windows.rs::windows_do_what_the_rules_say`, `sim.rs::output_is_correct_after_any_faults`.

**W-6** (done) A record for a window that is older than that is **too late**. If none of its windows accepts it,
it is dropped and counted. The count is visible in `StatsSnapshot::late` for an instance, and in `kafstream show`
for all tasks since the beginning. If the topology has dead letters, the record goes there, with the reason
`late` and the name of the store in `kstreams.store`. An output of a tick (including a delayed match,
J-15) has no original input record for dead letters. If it arrives too late at a window or interval
join it is counted but not sent to dead letters.

Checked by `windows.rs::late_records_correct_the_table_but_not_the_closed_result`,
`windows.rs::late_records_are_counted`.

**W-7** (done) There are three ways to use the result:

| | What it sends |
|---|---|
| `to(..)`, `to_sink(..)` | The current value of each window that changed, once per checkpoint or less often (A-31) |
| `changes()` | The new value after each change |
| `closed()` | One value per window, once the time of the task has reached its end plus one minute. `closed_after(..)` takes another duration, at most `keep` |

`closed()` never sends a second value for a window. Records that come after its time still correct the state and
`to(..)`. How many there were is visible in the statistics, because then the two are different. A window whose
first record comes after that has no result.

The result has exactly the records that were processed before its time was up, whenever the work is done (W-10).
So if a late record comes before the result was sent, the result is sent first, without it. For overlapping
windows, a skipped error behind `changes()` must not skip the closed result of another window. A cancelled send
fails the attempt even if another window also reports an error (F-4).

*Why running values are the default:* most uses want to see the counter grow, and they need corrections. Only
what cannot be taken back, such as an invoice or an alert, needs `closed()`.

`closed()` can be used more than once, but with the same time to wait. If it is new in an application that ran
without it before, the windows whose time is up already have no result.

An error in a step behind `closed()` fails the task, even with skip or dead letters (A-20): no record is to
blame, as in T-14. This includes a `map_async` call that exhausts its retries and the steps that process its
answer, even when a late record triggered the close.

Proven by `Windows.lean::closed_once`.
Checked by `windows.rs::late_records_correct_the_table_but_not_the_closed_result`,
`windows.rs::wrong_windows_are_rejected_at_startup`, `windows.rs::windows_do_what_the_rules_say`,
`windows.rs::an_error_behind_closed_is_not_that_of_a_late_record`,
`functions.rs::a_skipped_change_does_not_skip_a_close`, `sim.rs::output_is_correct_after_any_faults`,
`sim.rs::a_late_record_in_a_result_is_found`.

**W-8** (done) Results of `closed()` come in the order of the window ends, then of the keys, except for sessions
and for those that a late record has pulled ahead. Their time is the last millisecond of the window. So the
results per minute fall into the right hour if there is another window behind them.

Checked by `windows.rs::windows_of_windows_have_everything_when_they_close`.

**W-9** (done) The state of a window is deleted soon after W-5 stops to accept records for it, and never before
its result and its last change are written. Topics and tables keep their results: this does not delete anything
there.

Proven by `Windows.lean::not_deleted_early`, `Windows.lean::table_is_complete`.
Checked by `windows.rs::a_window_is_deleted_only_after_its_last_change_was_written`,
`sim.rs::deleting_a_window_too_early_is_found`.

**W-10** (done) Closing or deleting a million windows at once does not block the task. It does 1000 at a time,
with records and checkpoints in between. W-5 to W-7 hold from the first moment, because every decision looks
only at the record, the time of the task and the state, and not at how far this work is.

Proven by `Windows.lean::rounds_do_not_matter`, `Windows.lean::careless_depends_on_rounds`.
Checked by `windows.rs::windows_do_what_the_rules_say`, `windows.rs::sessions_do_what_the_rules_say`,
`sim.rs::output_is_correct_after_any_faults`.

**W-16** (done) If `closed()` is used, a session whose result was sent is not merged with one whose result is
still to be sent. A record whose own window, from its time to `gap` later, is not due yet never joins a session
that was sent: it begins a new one. A record that is due goes to the session around it, then to sessions near it
that were not sent, then to those that were, and only then begins one, which has no result. Without `closed()`,
all sessions near a record are merged.

*Why:* otherwise somebody who is active all day and has one late record would never be reported again, because
the session of the morning was sent already. Like this, every record that comes in time is in exactly one
result.

Proven by `Windows.lean::in_one_result`.
Checked by `windows.rs::sessions_do_what_the_rules_say`, `sim.rs::output_is_correct_after_any_faults`.

## Storage

**W-11** (done) The database key is the start of the window, its end, and then the key. Sessions of a key are
one entry.

*Why:* closed windows are then next to each other. Finding and deleting them is one scan, and SlateDB can drop
whole files during compaction. The price is that all windows of one key are not next to each other, which only
matters to readers.

Next to a store `x` is a store `x.notes` of the partition. It has the definition of the windows, the place up to
which windows are closed, those behind it that were closed because of a late record, the two counts of W-6 and
W-7, and for sessions, when to look at which key again. If the definition is another one than before, the task
does not start and says so: old state would be mixed with new windows. A new name for the store starts with an
empty one.

Checked by `windows.rs::another_kind_of_window_needs_another_store`, `key.rs::tools_find_windows`.

**W-12** (done) When a task starts, it loads the newest windows first (S-4). Old ones are loaded when a late
record needs them, or not at all (S-19).
No test: `sim.rs::output_is_correct_after_any_faults` starts tasks with room for a few entries, but whether
these are the best ones is only a matter of speed.

## Aggregating results again

**W-13** (done) The values of `changes()` replace each other, they are not to be added up: if an hour changes
from 1,204 to 1,207, a sum over hours would count both. The documentation of `changes()` says so. `closed()` has
each window once, so its values can be added up.

Checked by `windows.rs::windows_of_windows_have_everything_when_they_close`.

**W-15** (done) Results of `closed()` are older than the time of the task: at least by the time to wait. If the
steps behind it used that time, the last minutes of an hour would always be late for the hour, since both are
due at the same moment. So for them the time is another one: **everything that still has to be sent has at least
this time**. That is the time of the task minus the time to wait. While there are results that are due and not
sent yet (W-10), it is the time of the first of them. After several `closed()` in a row, or after `merge`, the
lowest one counts.

Windows behind `closed()` use this time for all decisions. So the results per hour are complete also with
`closed_after(Duration::ZERO)`. `Context::time()` and ticks (T-14) keep the time of the task.

If results go through a topic, the tasks that read it need the same. So a checkpoint also has a **sent time**,
which is the lowest one of the time of the task and those behind each `closed()` whose results go to a topic.
T-4 uses it.

Proven by `Windows.lean::results_are_never_late`.
Checked by `gate.rs::each_gate_adds_its_wait`, `windows.rs::windows_of_windows_have_everything_when_they_close`,
`sim.rs::forgetting_the_time_of_a_gate_is_found`, `sim.rs::output_is_correct_after_any_faults`.

**W-14** (done) **Tables that are grouped by another key.** `table.group_by(name, |key, value| ..)` puts the
entries of a table into groups, for example customers by city. `count`, `aggregate_with` and `aggregate` make a
table of the groups. It is always about the values that the table has now: if a customer moves, the old city has
one less.

- The task of a key remembers in the store `<name>.members` to which group the key belongs and which value it
  has added. If one of them changes, it sends the old one to be taken back and the new one to be added, through
  a topic as with `repartition`. If the group stays the same, this is a single message, so nobody sees a result in
  between.
- The aggregation needs a `remove` that undoes `add` (`trait Reversible`), and the order must not matter.
  `testing::check_reversible` checks it, together with `check_any_order`. `count`, `sum` and `avg` have one.
  `max` cannot have one, since nobody knows the second largest value any more, so it does not compile.
- The number of keys in each group is part of its state. A group without any is deleted. If it came and went
  between two checkpoints, its topic gets a deletion of something that was never there.
- An error in such an aggregation always stops the application, also with `OnError::Skip`. Otherwise a value
  that was never added would be taken back later, and the group would be wrong for good.

While changes are on their way, a key that moves can be in neither of the two groups for a moment, or in both.
When all have arrived, each key counts exactly once.

Windows have no `group_by`: they are deleted after some time, and that is not a change. The results of
`closed()` are sent once and stay, so `repartition` and any aggregation do the same for them.

Proven by `Groups.lean::group_is_its_members`. `Groups.lean::skipping_is_wrong` shows why errors cannot be
skipped.
Checked by `groups.rs`, `sim.rs::an_old_value_that_stays_in_its_group_is_found`,
`sim.rs::output_is_correct_after_any_faults`.

*Why a store of its own, and not the old value from the table:* joined tables have no state, so there the old
value is gone. And if the function that chooses the group is changed in a new version, the store still knows
where the value was added.
