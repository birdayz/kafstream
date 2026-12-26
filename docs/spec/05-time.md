# 05 Time

Windows, joins and alarms use **event time**: the time in the record, not the time when it is processed. So a
replay puts each record into the same windows as the first run. Only which records are late (W-6) can differ,
because that depends on the order in which partitions are read.

The hard part is to know when a point in time has passed. Kafka Streams takes the highest timestamp that a task
has seen. That has three well-known problems, which T-2 to T-5 avoid:

- One record from the year 2099 closes all windows.
- Without new records, nothing ever closes.
- After a repartition topic, a fast partition closes windows that a slow partition still has records for.

## The time of a task

**T-1** (planned) Each task has a **time**. It never goes back, and is part of the checkpoint. All rules about
windows, joins and alarms refer to it.

**T-2** (planned) Each source partition has a time: the highest timestamp of its records so far, but never later
than the real clock. The time of the task is the lowest of its partitions.

**T-3** (planned) For topics from outside: if a task has read a partition to its end, the time of that partition
goes to the moment when the task has last **sent a question** to the broker that was answered with "nothing
new", minus `idle_after` (default 30 s). So windows close in quiet times too. With `idle_after: None` it stands
still.

A record that reaches Kafka at most `idle_after` plus the grace period after its timestamp is therefore never
late because of this, even if the task hangs or is cut off from the broker. Proven by
`Time.lean::not_late_because_of_quiet`.

*Why not simply the real clock:* a task that is cut off for ten minutes would skip everything that was written
meanwhile. `Time.lean::own_clock_makes_records_late` shows it.

**T-4** (planned) For topics that the application writes itself: the time of a partition is the lowest time of
all tasks that write to the topic. It counts from the moment when everything is read that those tasks had
written by then. T-3 does not apply, because a topic can be quiet only because a task before it is behind.

So a record that is not late for the task that wrote it is not late for the task that reads it, whatever the
other tasks do. Proven by `Time.lean::not_late_because_of_others`, `Time.lean::time_moves_on`.

*How:* each task writes its time next to its checkpoint number, into the metadata of its committed offsets. An
instance reads those of all writing tasks with one request per interval. **Then** it asks for the ends of its
own partitions, including records of transactions that are still running. When a task has read up to there, the
time counts. This costs no extra records.

*Why this order:* the other way round, a record can be written and committed between the two questions, and the
time then skips it. `Time.lean::other_order_makes_records_late` shows it.

**T-5** (planned) A task without new input commits its time every `idle_after`, so that the tasks behind it move
on. That is a small Kafka transaction and no write to object storage.

**T-6** (planned) A task with several sources always takes the source whose next record has the lowest
timestamp. It waits for a source only if there are records that it has not fetched yet.

## Timestamps

**T-7** (planned) The time of a record is its Kafka timestamp. `timestamp_by(|v| ..)` takes it from the value
instead. The new time stays with the record, also in the next topics.

**T-8** (planned) First time moves on, then the record is processed. So an alarm for 12:00 rings before a record
of 12:05 is processed.

## Alarms

For everything that has to happen when nothing arrives: a session that ends, an order that was never paid.

```rust
orders.process(OPEN, on_order).on_alarm(|open, alarm, cx| {
    if let Some(order) = open.take() {
        cx.send(Reminder::for_order(order));
    }
    Ok(())
})
```

**T-9** (shelved) Each key of a `process` step has at most one alarm. `cx.wake_at(time)` sets or replaces it,
`cx.no_alarm()` removes it.

In a `Processor` (A-35), it is a field of the type `Alarm` in the state, with `set(time)` and `clear()`, and
`on_alarm` is a method.

*Why only one:* the state knows what comes next, so the function sets the next alarm when one has rung. Several
per key need names, and rules about what happens to the others.

**T-10** (shelved) An alarm rings once, when the time of the task has reached it. If several are due, they ring
in the order of their times, then of their keys. One in the past rings before the next record.

**T-11** (shelved) Alarms are state: part of the checkpoint, and exactly-once like everything else. Deleting the
state of a key does not delete its alarm.

**T-12** (shelved) Records that are sent when an alarm rings have the time of the alarm, the key, and no
headers.

**T-13** (planned) There are no alarms by the real clock. Because of T-3, event time is at most `idle_after`
behind it when nothing arrives, which is enough for timeouts.

**T-14** (planned) A processor can have a **tick**: `tick_every()` returns a duration, and `on_tick(state, cx)`
is called when the time of the task passes a multiple of it. If time jumps over several, it is called once. It
can use the fields that are `per_partition` (A-36). There is no current key, so those of a key are not
available. What it sends has a key, which has to be one of its own partition. This is checked by its hash, and
is an error of the task otherwise.

*What for:* collecting records and sending them together, or a ranking every ten seconds. Kafka Streams calls it
`punctuate`.
