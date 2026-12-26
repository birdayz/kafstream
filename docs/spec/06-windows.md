# 06 Windows

```rust
const VIEWS: Topic<Windowed<Page>, u64> = Topic::new("views-per-minute");

clicks
    .window(Tumbling::new(Duration::from_mins(1)))
    .count("views")
    .closed()
    .to(VIEWS);
```

## Kinds

| Window | Which ones a record belongs to |
|---|---|
| `Tumbling::new(size)` | One. They start at multiples of `size` since 1970 in UTC, plus an optional `offset` |
| `Hopping::new(size, every)` | All that contain it, `size / every` on average |
| `Session::new(gap)` | One per key and burst of activity: it ends when nothing happens for `gap` |
| `Calendar::daily(tz)`, `weekly`, `monthly` | One, from midnight to midnight in that time zone. A day can have 23 or 25 hours |

**W-1** (planned) The table above. The start belongs to a window, the end does not.

**W-2** (planned) `count`, `reduce` and `aggregate` work as without windows, for each key and window. The key of
the result is `Windowed<K>`, with `key()`, `start()` and `end()`.

**W-3** (planned) A record that connects two sessions merges them, with `merge` of the aggregation (A-28).
`count`, `reduce` and the ready-made ones have it. `aggregate` with a closure does not, so it takes a second
function for sessions, `Fn(&mut A, A)`.

**W-4** (planned) Records with a `Windowed<K>` go to the partition of `K` alone. So all windows of a key are in
one partition, in order, and can be joined with other data of the key.

## Results and late records

Two questions are apart here, which others mix up: when somebody sees a result, and how long it can still be
corrected.

```text
14:00 - 15:00   the value changes, and is sent with every checkpoint that changed it
15:01           closed() sends its one value
18:30           three late records: the table is corrected, closed() stays as it was
7 days later    the state is deleted
```

**W-5** (planned) A window accepts records until the time of the task has reached its end plus `keep`, which is
**7 days** unless `.keep(..)` says otherwise. Until then, a late record is a change like any other.

*Why so long:* the state is in object storage, where a hundred million small entries cost cents a month. And the
more records are accepted, the less a result depends on the order in which partitions are read. In Kafka Streams
the same state is on local disks and in a topic, so people keep it short.

**W-6** (planned) A record for a window that is older than that is **too late**. It is dropped and counted, and
the count is visible in the statistics and in `kstreams show`. If the topology has dead letters, it goes there,
with the reason `late`.

**W-7** (planned) There are three ways to use the result:

| | What it sends |
|---|---|
| `to(..)` | The current value of each window that changed, once per checkpoint or less often (A-31) |
| `changes()` | The new value after each change |
| `closed()` | One value per window, once the time of the task has reached its end plus one minute. `closed_after(..)` takes another duration, at most `keep` |

`closed()` never sends a second value for a window. Records that come after it still correct the state and
`to(..)`. How many there were is visible in the statistics, because then the two are different.

*Why running values are the default:* most uses want to see the counter grow, and they need corrections. Only
what cannot be taken back, such as an invoice or an alert, needs `closed()`.

**W-8** (planned) Results of `closed()` come in the order of the window ends, then of the keys. Their time is
the last millisecond of the window. So the results per minute fall into the right hour if there is another
window behind them.

**W-9** (planned) The state of a window is deleted in the checkpoint in which W-5 stops to accept records for
it. Topics and tables keep their results: this does not delete anything there.

**W-10** (planned) Closing or deleting a million windows at once does not block the task. It is spread over
several checkpoints, with records processed in between. W-6 holds from the first moment.

## Storage

**W-11** (planned) The database key is the start of the window, then the key. Sessions of a key are one entry.

*Why:* closed windows are then next to each other. Finding and deleting them is one scan, and SlateDB can drop
whole files during compaction. The price is that all windows of one key are not next to each other, which only
matters to readers.

**W-12** (planned) When a task starts, it loads the newest windows first (S-4). Old ones are loaded when a late
record needs them, or not at all (S-19).

## Aggregating results again

**W-13** (planned) The values of `changes()` replace each other, they are not to be added up: if an hour changes
from 1,204 to 1,207, a sum over hours would count both. The documentation of `changes()` says so. `closed()` has
each window once, so its values can be added up.

**W-14** (open) Tables that are grouped by another key, with the old value taken out and the new one put in.
That is what Kafka Streams calls a subtractor and Flink `retract`. Needed for the number of customers per city,
when one of them moves.
