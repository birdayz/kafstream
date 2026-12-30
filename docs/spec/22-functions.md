# 22 Functions

**A function runs once, from its first line to its last.** If it reads state that is not in memory, it waits
there and goes on. If it sends more than can leave at the moment, it waits there too. It is ordinary code,
without `async`:

```rust
fn on_tick(&self, state: &mut PartitionOf<Reminders>, cx: &mut TickContext<'_, User, String>) -> Result<()> {
    for (due, text) in state.due.drain(..end) {   // loads piece by piece, and forgets what is behind it
        cx.send(due.user, text);                  // waits if too much is on its way
    }
    Ok(())
}
```

Before, a function that found something missing was stopped with an error, and called again from the beginning
when it was there. Nobody understood that, scripts were run two or three times for each record, and whatever a
function had read or sent until its end had to fit in memory.

## Rules

**F-1** (building) **Nothing is run again.** For each record, tick and answer of a call, a function is called
once per attempt of the task. After a crash or an error the task goes back to its last checkpoint, and then the
record is processed again, as always (M-11).

**F-2** (building) **Reading waits.** `Map::get` gives the entry, or `None` if there is none. There is no error
for "not in memory". If object storage cannot be reached, it is tried again, and if that does not help, the task
fails and starts again. The function never sees any of it.

**F-3** (building) **A range is an iterator that loads in pieces.** `range` loads the next piece when it is
needed and keeps only a small part of what is behind it, so it does not matter how long the range is. `take(1)`
loads one piece. `drain` also removes the entries that it gives out.

**F-4** (building) **Sending waits.** At most some megabytes of a task are on their way to the brokers. When
there is more, `send` waits until there is room.

**F-5** (building) **What one call changes has to fit in memory**, because a checkpoint has all of it or
nothing. That are the entries that it writes or removes, not what it reads or sends. If there can be more,
`cx.again()` divides it (T-16).

**F-6** (building) **While one function waits, those of other keys go on.** Otherwise a task would load one
entry after the other. The result is the same as if the records were processed one after the other:

- Functions for the same key never overlap.
- What a function sends is held back until all records before it are done.
- State of the whole partition (`#[store(per_partition)]`) belongs to no key. A processor that has some waits
  until all records before it are done.
- Ticks and checkpoints wait until no function is in the middle.

**F-7** (building) **Each function has a stack of its own**, so it can be put aside in the middle, and the
thread does something else meanwhile. Reading something that is in memory costs nothing extra.

**F-8** (building) **A task stays on one thread.** A function can have things on its stack that must not get to
another thread, such as an `Rc`, or an interpreter that belongs to its thread. The compiler checks that for
`async` functions, but not here. When a task starts, it gets the thread with the fewest tasks.

**F-9** (planned) **Tasks can move to another thread again.** F-8 has a price: two busy tasks on one thread
cannot get out of each other's way while another thread is idle. A task may move when none of its functions is
in the middle, which is the case after each batch of records. What is needed: the engine's own state of a task
must be able to move, and whoever has state of the thread in functions has to be able to say no. **Not to be
forgotten:** this was put off only to get the rest done first.

## Why not something else

*`async` functions* would need nothing special, and the compiler would check F-8. But everything between a
source and a sink would have to be `async` too, also `map` and `filter`, with a price for each record. And user
code would be full of `await`.

*A thread for each function:* it can wait without any tricks, but going to another thread takes microseconds,
and hundreds of functions that wait at the same time would need as many threads. The simulation could not run it
either, because it has one thread and its own time.

*Naming the keys in advance:* a function often knows the next key only when it has read something.
