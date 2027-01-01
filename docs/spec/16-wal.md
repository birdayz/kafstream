# 16 Write-ahead log

**Our own log of changes, one for all tasks of an instance.** Each checkpoint writes there what has changed.
SlateDB keeps the tables, and asks us when it wants something from its log. So SlateDB has none of its own.

## Why

Before, the changes of each checkpoint were entries in SlateDB. They went through its log and often into its
tables, and later the real keys did the same. That was a log inside a log:

- **It cost too much.** S3 charges per request, and each task wrote a file per checkpoint. That is $13 a month
  for each task, however little has changed.
- **It needed memory.** Every change was in SlateDB twice, until a file was written.
- **SlateDB cannot know what counts.** After a crash it brings back all that is in its log. Only Kafka knows
  which checkpoints were committed.

A log does not need a database. It is written, read once after a crash, and deleted.

## How it works

1. **Write.** At a checkpoint, each task hands over what has changed. One writer puts the changes of all tasks
   into one object, `<state>/<application>/wal/<instance>-<number>`.
2. **Commit.** The Kafka transaction of each task has the *place* of its changes in the metadata of its offsets:
   the object, where they start, and how long they are.
3. **Apply**, every 10 checkpoints: the changes are given to SlateDB, each key once.
4. **Flush**, about once a minute: SlateDB writes them to files. After that, commits do not name their places
   any more.
5. **After a crash**, SlateDB asks for its log. The new owner reads the places from Kafka, and the changes from
   there.

Kafka is the table of contents, so the log has none. Nobody has to look for anything in it.

| | Written | Who reads it |
|---|---|---|
| Log | once per checkpoint, for all tasks together | a new owner after a crash, and others from outside |
| Tables | once per task and minute, or when there is a lot | the owner, and others from outside |
| Kafka metadata | with each commit | a new owner, and whoever cleans up |

**C-8** (done) **A commit names the places of all its checkpoints that are not in files of the tables yet.**
Changes that no commit names do not count. There can be 120 places at most, because Kafka allows 4 KB of
metadata. From 80 on, a flush starts, and with 120 the next checkpoint waits for it. Proven by
`Wal.lean::takeover`.
Checked by `state.rs::recovers_from_a_crash_at_any_point`, `sim.rs::output_is_correct_after_any_faults`.

**C-17** (done) **A place is only left out of a commit when somebody has waited until its changes are in a
file.** SlateDB has new keys only in memory until it writes such a file. Until then the log still has them.
After a crash in between, they are written once more, which changes nothing, because they are whole values. What
SlateDB says about its files is not enough: it can be ahead of what is saved. Proven by
`Wal.lean::forgetting_early_loses_state`.
Checked by `protocol.rs::forgetting_deleting_or_reading_too_early_is_found`,
`sim.rs::forgetting_where_changes_are_is_found`.

**C-14** (done) **A new owner reads exactly what the last commit names**, without what the files have already.
Each entry says of which task and which checkpoint it is. If one is missing or belongs to somebody else, the
task does not start.
Checked by `state.rs::recovers_from_a_crash_at_any_point`, `wal.rs::tasks_share_an_object_and_find_their_part`.

**C-10** (done) **Rules C-1 to C-7 hold as before.** An owner that was replaced can still write to the log. But
it cannot commit, so nobody ever reads that. Proven by `Wal.lean::commits_stay`,
`Wal.lean::works_with_the_right_state`, `Wal.lean::way_forward`.
Checked by `protocol.rs::exactly_once_in_every_interleaving`, `state.rs::a_new_owner_fences_the_old_one`.

**C-9** (done) **An object is deleted when it is older than an hour and no commit names it.** Both are
necessary: an application that was switched off for a week needs what its last commits name. A checkpoint that
takes longer than half an hour from its start to its commit fails, so that nobody names an object that is about
to be deleted. The hour is longer if a transaction may take longer than 15 minutes. All commits of the
application count, also those of tasks that the current version does not have. Proven by
`Wal.lean::deleting_what_is_named_loses_state`.
Checked by `protocol.rs::forgetting_deleting_or_reading_too_early_is_found`,
`sim.rs::deleting_what_is_named_is_found`.

**C-11** (done) **An object is written as soon as all running tasks have handed over their changes**, or after a
tenth of the checkpoint interval, 100 ms at most. All tasks take their checkpoints at the same moment. If
nothing has changed, nothing is written.
Checked by `wal.rs::tasks_share_an_object_and_find_their_part`.

**C-12** (done) **Tasks depend on each other as little as possible.** Each has its own transaction, and nobody
waits for a task that is busy. Up to four objects are written at the same time, so a slow one does not hold up
the next. If one cannot be written after five tries, the tasks in it start again from their last checkpoint, and
no others.
Checked by `sim.rs::output_is_correct_after_any_faults`.

**C-15** (done) **SlateDB has no log of its own.** It lets others write its log (`with_wal_writer`). Ours takes
what SlateDB gives it and does nothing, because it was saved before the commit already. The number of a file of
the log is the number of a checkpoint. SlateDB saves that number together with its files, so a file and what it
has are always in step. When a task starts, it writes a file, which shows that the database is still its own
(C-13).
Checked by `state.rs::recovers_from_a_crash_at_any_point`, `state.rs::an_owner_that_was_away_does_not_start`.

**C-16** (done) **State of a version before the log is refused.** If SlateDB has a log of its own in the folder,
the task does not start, and the error says why.
Checked by `state.rs::state_of_an_older_version_is_refused`.

**C-18** (done) **There is not too much to read after a crash.** A flush starts when there are 64 MB in the log
since the last one, or 4 MB in a small container, also if a minute is not over yet. A new owner reads the
changes one after the other, and not all at once.
No test: only in the simulation, with small numbers.

**C-20** (done) **The entries of the log are compressed** (S-26). Each task does it for its own entry, before
the entries come together in an object. So a new owner only reads and unpacks its own. The first byte of an
entry says how it was done. Entries of less than 256 bytes stay as they are, and those that would not get
smaller.
Checked by `compression.rs::what_is_packed_comes_back`, `wal.rs::tasks_share_an_object_and_find_their_part`,
`protocol.rs::exactly_once_in_every_interleaving`.

**C-19** (done) **Whoever only reads asks Kafka first, and then opens the files.** Kafka says where the last
changes are, and SlateDB reads them from our log, as for a new owner (`with_wal_reader`). So a reader sees
everything that is committed, and never anything else. If the files are newer than what Kafka has said, they are
enough. The other way round there could be a gap: files from before a flush, and a commit from after it, which
does not name those changes any more. It writes nothing, and the state does not change for as long as it is
open.

The log is an option: `AppReader::new(store, app)` only needs object storage, and sees what is in files.
`.with_wal(client)` adds the log, and takes a Kafka client that is connected already. The reader asks Kafka
itself each time that it opens a task, so nobody can get the order wrong. Proven by `Wal.lean::reader`,
`Wal.lean::tables_first_has_a_gap`.
Checked by `state.rs::readers_that_ask_kafka_see_the_last_commit`,
`protocol.rs::exactly_once_in_every_interleaving`, `sim.rs::output_is_correct_after_any_faults`,
`crash.rs::at_random`.

## What it brings

Measured on one machine, with 20 ms added to each read from object storage and 60 ms to each write:

| | Before | Now |
|---|---|---|
| 32 tasks, 20,000 orders per second: writes per second | 32 | 3.3 |
| What S3 would cost for that per month, with reads | $470 | $100 |
| Memory after four minutes of it | 930 MiB | 220 MiB |
| CPU for it | 24 us per order | 18 us |
| Input to committed output at 50,000 per second, p50 | 573 ms | 606 ms |
| As fast as possible, 16 tasks | 3.2 M/s, 1150 MiB | 3.4 M/s, 740 MiB |
| The same with `repartition_by` | 2.6 M/s | 2.6 M/s |

## What gets worse

- **One object has the changes of many tasks.** If it cannot be written, all of them go back to their last
  checkpoint. The results stay right.
- **Reading from outside (S-10) needs Kafka to be up to date.** With only the files, the state can be a minute
  old.
- **All tasks commit at the same moment.**

## Open questions

- **Shorter checkpoints:** four per second would cost about as much as one per second did before. Whether that
  should be the default is decided when it is measured.
