# 17 Early results

**Planned:** no code yet. What we want to decide before that is under [Open questions](#open-questions).

Today a result can be read when the checkpoint is committed. With `key_by` it takes one checkpoint more. An
output topic can leave that out: its records are sent as soon as they exist, and **at least once**. All the rest
stays exactly-once.

It also makes checkpoints cheaper. If nobody waits for them, they can be 10 seconds apart instead of one, which
costs about $100 instead of $470 a month for 32 tasks ([BENCHMARKS.md](../../BENCHMARKS.md)).

```rust
totals.to(DASHBOARD).early();          // at once, perhaps twice
totals.changes().to(BILLING);          // with the checkpoint, exactly once
```

## Rules

**O-41** (planned) `to(topic).early()` works for streams and tables, for each topic on its own. A producer
without transactions writes these records. A table sends the newest value of each key that has changed, and
`changes()` every change.

**O-42** (planned) **Nothing gets lost.** A checkpoint is only committed when Kafka has confirmed all early
records that belong to it. If that fails, the task goes back to its last checkpoint and sends them again.

**O-43** (planned) **Everything else is as before.** State, input offsets, topics between the steps of an
application (`key_by`, `group_by`), sinks and other output topics are part of the transaction. So the
application itself never counts anything twice, and C-1 to C-7 do not change.

**O-44** (planned) Early records are sent after each slice (A-51), when the records of the slice are completely
done. While a request to a broker is under way, the next ones collect. So with little load a result leaves after
some milliseconds, and with a lot of load the batches get bigger. Nobody has to set a time.

**O-45** (planned) Each early record has the header `kstreams.version`: the number of the owner of the task,
which gets higher with each start or takeover, then the checkpoint, then the number of the record in it. For the
same key, the higher version is the newer one. A reader that keeps the version with each value and ignores lower
ones is always right in the end, also in the cases of O-46.

There is no ID as in O-24, because a second try does not have to give the same records: a task with several
topics may read them in another order.

**O-46** (planned) **What readers can see**, and only after a crash, an error or a move of a task:

- The same result twice.
- Results that do not count. A total goes from 3 to 5, back to 4, and to 5 again. With several input topics, the
  numbers in between can also be different ones.
- A result of `closed()` twice, and with another value the second time.
- An old value after a newer one. An owner that was replaced and does not know it yet can still write. If the
  key does not change again, **the old value stays the last one in the topic**. Only the version (O-45) shows
  it.

The last one is rare, since the old owner has to hang exactly between processing and sending. But it is the
reason why this is not for data that has to be right without looking at the version.

**O-47** (planned) The application does not start if

- it reads an early topic itself. It would count records twice.
- a topic is written both early and not. There would be no order between the two.
- `early()` comes together with `every(..)` (A-31), which asks for the opposite.

**O-48** (planned) With `on_error: Retry` (A-20), a task that fails goes back to its checkpoint again and again,
and sends the early records before the error each time. The pause between two tries gets longer, up to 10 s, as
in O-24.

## For whom

| Reader | |
|---|---|
| A dashboard, a cache, a search index: shows the newest value of a key | good, best with the version |
| An alert that may come twice | good |
| Adds up what it reads, or sends an e-mail or a payment for each record | no, use a normal topic |
| Another application of ours that counts or joins | no, use a normal topic |

Who needs both writes two topics.

## What it does not make faster

With `key_by`, the first step still waits for its checkpoint, because the next one only reads what is committed.
Only the last step is early. So with one `key_by` and 10 seconds, results take about 5 seconds instead of 10. If
they have to be fast, keep the interval short.

## Before it is built

- **Proof** (V-1): nothing is lost, whichever owners are still running; the highest version of a key is right
  when all have come to rest; and an example of how the topic without versions stays wrong.
- **Simulation:** early topics in random topologies. The checks are that every committed result is there, that
  the highest version of each key is that of the reference, and that all other outputs are still exactly-once. A
  planted bug that commits before the records are confirmed has to be found.
- **Measurement:** the time until a result can be read, with checkpoints of 1 and 10 seconds, with and without
  `key_by`. The goal without `key_by` is less than 100 ms at the median, whatever the interval.

## Why not something else

*A switch for the whole application*, like `at_least_once` in Kafka Streams: then the topics of `key_by` would
have records twice as well. A total behind it would be too high after a crash, and would **stay** too high. It
would save about half of the time with `key_by` (1.0 s became 0.5 s on Kafka, with checkpoints of 250 ms), but
state that is wrong for good is not worth that.

*Readers that also read what is not committed:* a task collects its output and sends most of it only with the
checkpoint. So there is little to see earlier. And a reader cannot tell what will count.

*Many small transactions for early results:* old owners could not write any more, so the last case of O-46 would
be gone. But each transaction writes a marker to each partition, and there are too many of those already at 250
ms (B-9).

## Open questions

1. **Can the broker stop an old owner?** Kafka refuses a producer with an old epoch. If that also worked for
   records without a transaction, on Kafka and on Redpanda, the last case of O-46 would be gone. It has to be
   tried with both.
2. **Should `closed()` be allowed?** People expect a single, final result from it. Forbidding `early()` behind
   it is safer, and allowing it is faster.
3. **Is `early` the right name?** It says what one gets, and not what one gives up. `to_at_least_once` would be
   like O-24.
4. **Should `key_by` be able to do it too?** The next step would have to recognize what it has seen already.
   That needs a second try to give exactly the same records, which a task with several topics does not promise
   today.
