//! Plain functions that wait in the middle (F-7 in `docs/spec`).
//!
//! A [`Fiber`] runs a future on a stack of its own. Whatever is called in there, however deep, can wait for another future
//! with [`wait`]. Then the whole stack is put aside, and the thread does something else until it goes on.
//!
//! That is only safe on the same thread, because nobody knows what is on that stack (F-8). [`Stays`] sees to it.

use std::cell::{Cell, RefCell};
use std::mem::ManuallyDrop;
use std::pin::{Pin, pin};
use std::ptr::NonNull;
use std::task::{Context, Poll, Waker};
use std::thread::ThreadId;

use corosensei::stack::DefaultStack;
use corosensei::{Coroutine, CoroutineResult, Yielder};

use crate::telemetry::Active;
use crate::{Error, Result};

/// Only as much of it as is used needs memory.
const STACK: usize = 2 << 20;

/// It goes on with the waker of the poll that has woken it, and stops to wait, or for good with an error.
type Routine<T> = Coroutine<NonNull<Waker>, Option<Error>, T, DefaultStack>;
type Stop = Yielder<NonNull<Waker>, Option<Error>>;

#[derive(Clone, Copy)]
struct Here {
    stop: NonNull<Stop>,
    waker: NonNull<Waker>,
}

thread_local! {
    /// The fiber that is running. There can be one inside of another.
    static HERE: Cell<Option<Here>> = const { Cell::new(None) };
}

/// Making one takes some microseconds, and the memory that it has used stays with it.
const SPARE: usize = 256;

thread_local! {
    static STACKS: RefCell<Vec<DefaultStack>> = const { RefCell::new(Vec::new()) };
}

/// It is there until it is dropped.
pub(crate) struct Fiber<T>(Option<Routine<Result<T>>>);

impl<T> Drop for Fiber<T> {
    fn drop(&mut self) {
        if let Some(routine) = self.0.take()
            && routine.done()
        {
            // Not when the thread ends.
            let _ = STACKS.try_with(|all| {
                let mut all = all.borrow_mut();
                if all.len() < SPARE {
                    all.push(routine.into_stack());
                }
            });
        }
    }
}

impl<T: 'static> Fiber<T> {
    pub fn new(future: impl Future<Output = Result<T>> + 'static) -> Self {
        let stack = STACKS.with(|all| all.borrow_mut().pop());
        let stack =
            stack.unwrap_or_else(|| DefaultStack::new(STACK).expect("there is room for a stack"));
        // Large ones do not get to another stack.
        let future = Box::pin(future);
        Fiber(Some(Coroutine::with_stack(
            stack,
            move |stop: &Stop, waker| {
                let stop = NonNull::from(stop);
                HERE.set(Some(Here { stop, waker }));
                wait(future)
            },
        )))
    }
}

impl<T> Future for Fiber<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<T>> {
        // Also after a panic, because that stack is gone then.
        struct Before(Option<Here>);
        impl Drop for Before {
            fn drop(&mut self) {
                HERE.set(self.0);
            }
        }
        let _before = Before(HERE.take());
        let routine = self.0.as_mut().expect("there until it is dropped");
        match routine.resume(NonNull::from(cx.waker())) {
            CoroutineResult::Yield(None) => Poll::Pending,
            // What is on its stack is dropped together with it.
            CoroutineResult::Yield(Some(e)) => Poll::Ready(Err(e)),
            CoroutineResult::Return(result) => Poll::Ready(result),
        }
    }
}

/// Waits for something in the middle of a plain function. Whoever calls this must not hold anything that others on this
/// thread could need meanwhile. Panics outside of a fiber.
pub(crate) fn wait<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        let here = HERE.get().expect("this can only wait in a task");
        // SAFETY: it belongs to the poll that has resumed this fiber, which is on the stack below and waits for us.
        let waker = unsafe { here.waker.as_ref() };
        if let Poll::Ready(done) = future.as_mut().poll(&mut Context::from_waker(waker)) {
            return done;
        }
        stop(here, None);
    }
}

/// Ends the fiber with an error, whatever it is doing. This is for what no function can do anything about.
pub(crate) fn fail(e: Error) -> ! {
    match HERE.get() {
        Some(here) => stop(here, Some(e)),
        None => panic!("{e:#}"),
    }
    unreachable!("nobody goes on with it")
}

fn stop(here: Here, e: Option<Error>) {
    // Others must not add to the trace of this record.
    let active = Active::leave();
    // SAFETY: it is at the bottom of the stack that we are on.
    let waker = unsafe { here.stop.as_ref() }.suspend(e);
    active.enter();
    HERE.set(Some(Here { waker, ..here }));
}

/// Something that must not get to another thread, for those who only take what may. It panics there.
pub(crate) struct Stays<T> {
    thread: ThreadId,
    inner: ManuallyDrop<T>,
}

// SAFETY: nobody gets to what is in there from another thread, not even to drop it.
unsafe impl<T> Send for Stays<T> {}

impl<T> Stays<T> {
    pub fn new(inner: T) -> Self {
        Stays {
            thread: std::thread::current().id(),
            inner: ManuallyDrop::new(inner),
        }
    }

    fn is_here(&self) -> bool {
        std::thread::current().id() == self.thread
    }
}

impl<F: Future> Future for Stays<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        assert!(self.is_here(), "a task has changed its thread");
        // SAFETY: it never moves out of there.
        unsafe { self.map_unchecked_mut(|s| &mut *s.inner) }.poll(cx)
    }
}

impl<T> Drop for Stays<T> {
    fn drop(&mut self) {
        if self.is_here() {
            // SAFETY: nobody uses it after this.
            unsafe { ManuallyDrop::drop(&mut self.inner) }
        } else {
            // Better lost than used in the wrong place.
            tracing::error!("something of a task was left on another thread");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use tokio::time::sleep;

    use super::*;

    const MS: Duration = Duration::from_millis(1);

    /// Calls itself so often, and waits each time.
    fn deep(n: u32, log: &Rc<Cell<u32>>) -> u32 {
        if n == 0 {
            return 0;
        }
        wait(sleep(MS));
        log.set(log.get() + 1);
        deep(n - 1, log) + n
    }

    #[tokio::test(start_paused = true)]
    async fn plain_functions_wait_while_others_go_on() {
        let fibers = [3, 10, 7].map(|n| {
            Stays::new(Fiber::new(async move {
                let log = Rc::new(Cell::new(0));
                sleep(MS).await;
                let sum = deep(n, &log);
                // One inside of the other.
                let inner = Fiber::new(async move { Ok(deep(2, &Rc::default())) });
                Ok((sum, log.get(), inner.await?))
            }))
        });
        let started = tokio::time::Instant::now();
        let jobs = fibers.map(tokio::spawn);
        let mut results = Vec::new();
        for job in jobs {
            results.push(job.await.unwrap().unwrap());
        }
        assert_eq!(results, [(6, 3, 3), (55, 10, 3), (28, 7, 3)]);
        // They have waited at the same time.
        assert!(started.elapsed() < 20 * MS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stack_is_cleaned_up_wherever_it_ends() {
        struct Noted(Rc<Cell<u32>>);
        impl Drop for Noted {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }
        let count = Rc::new(Cell::new(0));
        let run = |f: fn()| {
            let noted = Noted(count.clone());
            Fiber::new(async move {
                let _noted = noted;
                wait(sleep(MS));
                f();
                Ok(())
            })
        };
        // An error that nobody can catch.
        let error = run(|| fail(anyhow::anyhow!("no storage")))
            .await
            .unwrap_err();
        assert_eq!((error.to_string(), count.get()), ("no storage".into(), 1));
        // A panic.
        let panics = std::panic::AssertUnwindSafe(run(|| panic!("a mistake")));
        let result = futures::FutureExt::catch_unwind(panics).await;
        assert!(result.is_err() && count.get() == 2);
        // Nobody waits for it any more.
        let noted = Noted(count.clone());
        let late = Fiber::new(async move {
            let _noted = noted;
            wait(sleep(10 * MS));
            Ok(())
        });
        let _ = tokio::time::timeout(5 * MS, late).await.unwrap_err();
        assert_eq!(count.get(), 3);
        assert!(HERE.get().is_none());
    }

    #[expect(clippy::disallowed_methods, reason = "this is about threads")]
    fn elsewhere(f: impl FnOnce() + Send + 'static) -> std::thread::Result<()> {
        std::thread::spawn(f).join()
    }

    #[test]
    fn nothing_is_used_on_another_thread() {
        let here = Stays::new(Rc::new(1));
        elsewhere(move || drop(here)).unwrap();
        let here = Stays::new(async { Rc::new(1) });
        assert!(elsewhere(move || drop(futures::executor::block_on(here))).is_err());
    }
}
