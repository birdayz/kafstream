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

**W-3** (planned) A record that connects two sessions merges them. So `aggregate` over sessions takes a second
function, `Fn(&mut A, A)`. For `count` and `reduce` that is clear without one.

**W-4** (planned) Records with a `Windowed<K>` go to the partition of `K` alone. So all windows of a key are in
one partition, in order, and can be joined with other data of the key.

## Closing

**W-5** (planned) A window **closes** when the time of the task reaches its end plus the **grace** period, which
is one minute unless `.grace(..)` says otherwise.

*Why a default at all, and not zero:* records are often a bit out of order. Zero would silently drop them, and
people find that out much later.

**W-6** (planned) A record for a closed window is **late**. It is dropped and counted, and the count is visible
in the statistics and in `kstreams show`. If the topology has dead letters, late records go there, with the
reason `late`.

**W-7** (planned) There are three ways to use the result:

| | What it sends |
|---|---|
| `to(..)` | The current value of each window that changed, once per checkpoint |
| `changes()` | The new value after each change |
| `closed()` | One value per window, when it closes. It is final |

**W-8** (planned) Results of `closed()` come in the order of the window ends, then of the keys. Their time is
the last millisecond of the window. So the results per minute fall into the right hour if there is another
window behind them.

**W-9** (planned) When a window closes, its state is deleted, in the same checkpoint in which `closed()` sends
its value. `.keep(duration)` keeps it longer, for those who read the state. Topics and tables keep their
results: closing a window does not delete anything there.

**W-10** (planned) Closing a million windows at once does not block the task. It is spread over several
checkpoints, with records processed in between. W-6 holds from the first moment.

## Storage

**W-11** (planned) The database key is the start of the window, then the key. Sessions of a key are one entry.

*Why:* closed windows are then next to each other. Finding and deleting them is one scan, and SlateDB can drop
whole files during compaction. The price is that all windows of one key are not next to each other, which only
matters to readers.
