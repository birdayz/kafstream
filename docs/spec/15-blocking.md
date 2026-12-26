# 15 Blocking

A consumer of Kafka commits one number for a partition: everything before it is done. So one record that cannot
be processed holds up all behind it, also those that have nothing to do with it. But the order only matters for
records of the same key. This application has state that is committed together with the offset, so it can say
"everything before this number, except these".

**B-1** (planned) **Only the key waits.** If a record cannot be processed now, it is **parked** in the state,
and the task goes on with the next one. Later records of the same key are parked behind it. Everything a key has
to wait for is its own.

**B-2** (planned) Parked records are part of the checkpoint, like all state. So nothing is lost, they move with
their task, also to another number of partitions (N-7), and each still counts once, in the order of its key.
Proven by `Parking.lean::in_order`, `Parking.lean::nobody_waits_for_others`.

A record is never processed while an older one of its key is parked, even if it could be.
`Parking.lean::careless_changes_the_order` shows why.

## Why a record is parked

**B-3** (planned)

| Reason | How it goes on |
|---|---|
| A function returns an error, or the record cannot be decoded | Tried again after 1 s, then less and less often, up to once a minute. And when the application starts, because the code may be a new one |
| An answer from outside is missing (A-49) | When it is there. Until then, the other keys of the chunk go on, and their questions are sent together |
| A sink refuses an item, or fails to write it (O-27) | As for an error |

This is `OnError::Park`, and becomes the default instead of `Retry` (A-20), which holds up the partition. A
record without a key cannot be parked, because nobody knows which others are behind it. It is handled as `Retry`
says.

**B-4** (planned) A key is tried again on its own, whatever other keys do. When its first record is through, the
others follow at once.

**B-5** (planned) There is a limit for the records that a task may park, 10,000 by default. If it is reached,
the task stops reading. Then it is not a single record that is wrong, but a service that is away or an error in
the code, and parking the whole topic does not help.

## What it means for others

**B-6** (planned) The time of the task (T-1) does not wait for parked records. When they are processed, they are
late and correct the windows that they belong to (W-5). `closed()` may have sent its value by then, and the
statistics count that (W-7).

*Why not wait:* then one record would hold up all windows of the partition, and of all tasks behind it.

**B-7** (planned) State that is shared by a partition (A-42) sees the records in the order in which they are
processed. The order between keys can then be another one than in the topic. It was chance before, as soon as
there is more than one source (M-7).

**B-8** (planned) It must not go unnoticed. The number of parked keys and the age of the oldest one are in the
statistics and in `kstreams show`. `kstreams parked APP` lists them with their errors, `kstreams parked APP KEY
--retry` tries one now, and `--drop` sends its first record to the dead letters, so that the others can go on.

## Open transactions

**B-9** (planned) A transaction that is open holds up all readers of the partitions that it has written to, also
for the records of other tasks. So a checkpoint first writes the state to object storage, and sends its output
after that. The transaction is then open for some requests to Kafka, and not for a write to S3. Only when more
output piles up than fits in memory, it is opened earlier.

How much this helps has to be measured.
