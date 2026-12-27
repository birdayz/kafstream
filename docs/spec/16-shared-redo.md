# 16 Shared redo objects

**Shelved:** a draft that we keep in mind, and nobody is going to build it now (see [Order of
work](README.md#order-of-work)). Until then, each task writes its own object per checkpoint, as in
[03](03-checkpoints.md).

## Why it would be good

S3 charges per request and not per byte. Each task writes at least one object per checkpoint, so 32 tasks at one
second cost about $470 a month in requests. One object for all of them would cost about $13. And checkpoints
several times per second become affordable: at 250 ms about $52 a month and instance, instead of $1,900.

## Why we do not build it

It ties tasks together that are independent today, and that independence is what makes crashes and moves simple:

- If a write fails or is slow, all tasks in the object wait for it, and not only one.
- An object can only be deleted when all tasks in it are done with it. One that is stuck keeps the objects of
  all others.
- A new owner may need an object that another instance wrote, with the data of other tasks in it.
- A bug here can damage the state of many tasks at once.

It also leads to more of that: 250 ms with `key_by` needs fewer transactions (B-9), and one transaction for all
tasks of an instance would mean that an error of one of them takes back the work of all.

There are other ways to spend less that keep tasks independent:

- **Fewer partitions**, also for a `key_by` (R-14). The cost grows with the number of tasks, and hardly with
  that of the records. A task can do a lot: 32 of them had 1,600 records per second each when this was measured,
  and one thread can do more than 400,000.
- **A longer interval**, if results may come later. With 10 seconds it is about $100 instead of $470.

So it is worth another look if somebody needs many partitions, results within less than a second, and pays for
the requests.

## The draft

**C-8** (shelved) All tasks of an instance write their redo records into one object per checkpoint interval. The
offset metadata of a task names the object and the range in it.

**C-9** (shelved) An object is deleted when all tasks in it have applied its changes durably. A task may have
moved in the meantime, so what counts is what its database says, not what the instance remembers that wrote the
object.

**C-10** (shelved) Rules C-1 to C-7 hold as before. SlateDB does not protect these objects against an old owner,
and does not have to: an object counts only if a committed offset names it, and C-6 takes the right to commit
away from the old owner. The Lean model gets this variant before the code does.

**C-11** (shelved) With one object per instance, the default interval is **250 ms**. An object is written when
the interval is over or enough changes have piled up, whichever comes first, and none if nothing has changed.
While one is being written, the next one collects. So under load, or when the storage is slow, objects get
bigger and not more frequent.

**C-12** (shelved) No task waits for another one to process its records. The object has the changes of all tasks
that are ready, the others are in the next one. Each task still commits its own Kafka transaction once the
object is durable.

## Open questions

- The number of Kafka transactions grows with shorter intervals: with 32 tasks and 250 ms, 128 per second, each
  with a marker in every partition it has written to. Without `key_by` that is fine, with it they are too many
  (B-9). This has to be solved before 250 ms becomes the default.
- Who deletes the objects of an instance that never comes back?
- How do tools that read the state from outside find changes that are not applied yet?
- What happens to the storage of sinks (O-23), which is in the redo records too?
