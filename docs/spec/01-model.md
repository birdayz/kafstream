# 01 Model

An **application** has an ID and a **topology**: what to do with the records of some topics. It runs as any
number of **instances**, which are processes with the same application ID. Instances share the work.

A **record** has a key, a value, a time and headers. A **stream** is a sequence of records. A **table** has one
value per key, which changes over time.

## Tasks

**M-1** (done) A topology is split into **sub-topologies** wherever records go through a topic. Sources that are
merged or joined are in the same sub-topology. Its name is that of its first source, in alphabetical order.
Checked by `topology.rs::one_part_per_group_of_sources`.

**M-2** (done) A sub-topology has one **task** per partition. Task 3 reads partition 3 of all its sources. A
task is the unit of work, state, transactions and recovery.
Checked by `crash.rs::at_random_with_repartitioning`.

**M-3** (done) All sources of a sub-topology need the same number of partitions. Otherwise the application does
not start, and the error names the topics and their numbers.
No test: comes with the simulation.

**M-4** (done) A topology has no cycles. Otherwise the application does not start, and the error shows the
cycle.
Checked by `topology.rs::sorted_by_data_flow_and_cycles_are_rejected`.

## Order

**M-5** (done) A task processes the records of a partition in the order of their offsets.
Checked by `crash.rs::at_random`, `Task.lean::exactly_once`.

**M-6** (done) Records that one task writes to one partition stay in order. There is no order between records of
different tasks.
Checked by `Network.lean::channel_order`.

**M-7** (done) A task with several sources processes their records in the order of their timestamps, as far as
they are out of order only between the sources. See T-6.
Checked by `order.rs::records_of_several_topics_are_in_the_order_of_their_times`.

## Keys and partitions

**M-8** (done) A record goes to partition `murmur2(key) % partitions`, the same as with the Java client. So one
task sees all records of a key.
Checked by `Aggregate.lean::key_has_one_partition`.

**M-9** (done) A record without a key goes to any partition.
Checked by `output.rs::records_without_a_key_are_spread`.

**M-10** (done) If the sources of a task share state for each key, as in a join, the task compares the first
1,000 keys of each source with M-8 when it starts. If one is in the wrong partition, the producer of that topic
uses another partitioner. The task then fails, and the error says so. With a single source it only matters that
a key is always in the same partition, whichever that is, **except** for a task with a wake map
(T-17). It checks every keyed record of every source against M-8 before processing, even on a single
source. Otherwise a delayed send could fail the partition check only after committing its queue.
All readers of one source must agree on how many bytes
to leave out of the partition key (`Key::TAIL`), even for a single partition. Reject a topology that mixes them:
the same key also decides which records cannot run together (F-6).
Checked by `order.rs::a_topic_with_another_partitioner_is_refused`,
`order.rs::waiting_on_a_single_source_requires_java_partitioning`,
`topology.rs::readers_agree_on_the_partition_key`.

*Why:* in Kafka Streams, a join with such a topic silently finds nothing.

## Functions

**M-11** (done) Processing callbacks run once for a record (F-1). Only after a crash or an error, they are
called again for the records since the last checkpoint, and then only the last call has an effect that anybody
can see. So they may even be random. They must not have effects of their own, except in `for_each` and
`inspect`. A timestamp extractor is not a processing callback. It must be deterministic: ordering the inputs and
advancing time can ask for the same timestamp more than once.
Checked by `Task.lean::exactly_once`.
