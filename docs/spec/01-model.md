# 01 Model

An **application** has an ID and a **topology**: what to do with the records of some topics. It runs as any
number of **instances**, which are processes with the same application ID. Instances share the work.

A **record** has a key, a value, a time and headers. A **stream** is a sequence of records. A **table** has one
value per key, which changes over time.

## Tasks

**M-1** (building) A topology is split into **sub-topologies** wherever records go through a topic. Sources that
are merged or joined are in the same sub-topology.

**M-2** (done) A sub-topology has one **task** per partition. Task 3 reads partition 3 of all its sources. A
task is the unit of work, state, transactions and recovery.
Checked by `crash.rs::at_random_with_repartitioning`.

**M-3** (building) All sources of a sub-topology need the same number of partitions. Otherwise the application
does not start, and the error names the topics and their numbers.

**M-4** (building) A topology has no cycles. Otherwise the application does not start, and the error shows the
cycle.

## Order

**M-5** (done) A task processes the records of a partition in the order of their offsets.
Checked by `crash.rs::at_random`, `Task.lean::exactly_once`.

**M-6** (done) Records that one task writes to one partition stay in order. There is no order between records of
different tasks.
Checked by `Network.lean::channel_order`.

**M-7** (planned) A task with several sources processes their records in the order of their timestamps, as far
as they are out of order only between the sources. See T-6.

## Keys and partitions

**M-8** (done) A record goes to partition `murmur2(key) % partitions`, the same as with the Java client. So one
task sees all records of a key.
Checked by `Aggregate.lean::key_has_one_partition`.

**M-9** (building) A record without a key goes to any partition.

**M-10** (planned) A task compares the first 1,000 keys of each source with M-8. If they are in the wrong
partition, the producer of that topic uses another partitioner. A task with state or a join then fails, and the
error says so.

*Why:* in Kafka Streams, a join with such a topic silently finds nothing.

## Functions

**M-11** (done) Functions of the user may be called more than once for a record, but only one call has an effect
that anybody can see. So they may even be random. They must not have effects of their own, except in `for_each`
and `inspect`.
Checked by `Task.lean::exactly_once`.
