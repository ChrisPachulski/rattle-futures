//! Futures, and methods for every future.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, TryLockError};
use std::task::{Context, Poll, Wake, Waker};

use crate::slab::Slab;

pub use crate::both::{Either, Join, JoinAll, Select, join, join_all, select};
pub use std::future::{Pending, Ready as ReadyFuture, pending, ready};

/// A future whose type is forgotten.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What can be done with any future.
pub trait FutureExt: Future {
    fn boxed<'a>(self) -> BoxFuture<'a, Self::Output>
    where
        Self: Sized + Send + 'a,
    {
        Box::pin(self)
    }

    /// A future that can be cloned. Each clone gets the output, which is computed once.
    fn shared(self) -> Shared<Self>
    where
        Self: Sized,
        Self::Output: Clone,
    {
        let inner = SharedInner {
            future: Mutex::new(Some(Box::pin(self))),
            output: OnceLock::new(),
            wakers: Arc::new(SharedWakers { waiting: Mutex::new(Slab::new()) }),
        };
        Shared { inner: Some(Arc::new(inner)), place: None }
    }

    /// Turns a panic into an error. Under Rattle a panic ends the process, so there it never does.
    /// It doesn't ask for `UnwindSafe`, as futures-util does: Rattle's `AssertUnwindSafe` is no future, so
    /// callers have to be able to call this on a future that can't promise it.
    fn catch_unwind(self) -> CatchUnwind<Self>
    where
        Self: Sized,
    {
        CatchUnwind { future: Box::pin(self) }
    }

    /// Polls once.
    fn now_or_never(self) -> Option<Self::Output>
    where
        Self: Sized,
    {
        let mut future = Box::pin(self);
        match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        }
    }
}

impl<F: Future + ?Sized> FutureExt for F {}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct CatchUnwind<F> {
    future: Pin<Box<F>>,
}

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send + 'static>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = &mut self.get_mut().future;
        match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

struct SharedInner<F: Future> {
    /// Locked by the clone that polls it. Gone once it is ready.
    future: Mutex<Option<Pin<Box<F>>>>,
    /// Set before the clones that wait are woken.
    output: OnceLock<F::Output>,
    wakers: Arc<SharedWakers>,
}

/// Wakes all clones that wait.
struct SharedWakers {
    waiting: Mutex<Slab<Option<Waker>>>,
}

impl Wake for SharedWakers {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut wakers: Vec<Waker> = Vec::new();
        {
            let mut waiting = self.waiting.lock().unwrap();
            for index in 0..waiting.capacity() {
                if let Some(slot) = waiting.get_mut(index) {
                    if let Some(waker) = slot.take() {
                        wakers.push(waker);
                    }
                }
            }
        }
        for waker in wakers {
            waker.wake();
        }
    }
}

/// The future of `FutureExt::shared`.
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Shared<F: Future> {
    /// Gone once this clone gave the output.
    inner: Option<Arc<SharedInner<F>>>,
    /// This clone's place among those that wait.
    place: Option<usize>,
}

impl<F: Future> Shared<F>
where
    F::Output: Clone,
{
    /// The output, if it is there and this clone hasn't given it yet.
    pub fn peek(&self) -> Option<&F::Output> {
        match &self.inner {
            Some(inner) => inner.output.get(),
            None => None,
        }
    }

    /// Whether both are clones of one future, and neither gave its output yet.
    pub fn ptr_eq(&self, other: &Shared<F>) -> bool {
        match (&self.inner, &other.inner) {
            (Some(own), Some(others)) => Arc::ptr_eq(own, others),
            _ => false,
        }
    }

    /// Leaves its place among those that wait, and the future to the other clones.
    fn finish(&mut self, output: F::Output) -> Poll<F::Output> {
        self.leave();
        self.inner = None;
        Poll::Ready(output)
    }
}

impl<F: Future> Shared<F> {
    fn leave(&mut self) {
        if let (Some(inner), Some(place)) = (&self.inner, self.place.take()) {
            let waker = inner.wakers.waiting.lock().unwrap().remove(place);
            drop(waker);
        }
    }
}

impl<F: Future> Future for Shared<F>
where
    F::Output: Clone,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        let inner = match &this.inner {
            Some(inner) => inner.clone(),
            None => panic!("Shared future polled again after completion"),
        };
        if let Some(output) = inner.output.get() {
            return this.finish(output.clone());
        }
        {
            // Before looking again, so that a clone which is about to finish wakes this one.
            let mut waiting = inner.wakers.waiting.lock().unwrap();
            let waker = cx.waker();
            match this.place {
                Some(place) => {
                    if let Some(slot) = waiting.get_mut(place) {
                        let is_same = match slot {
                            Some(kept) => kept.will_wake(waker),
                            None => false,
                        };
                        if !is_same {
                            *slot = Some(waker.clone());
                        }
                    }
                }
                None => this.place = Some(waiting.insert(Some(waker.clone()))),
            }
        }
        if let Some(output) = inner.output.get() {
            return this.finish(output.clone());
        }
        let mut slot = match inner.future.try_lock() {
            Ok(slot) => slot,
            Err(TryLockError::WouldBlock) => return Poll::Pending,
            Err(TryLockError::Poisoned(_)) => panic!("inner future panicked during poll"),
        };
        let waker = Waker::from(inner.wakers.clone());
        let polled = match slot.as_mut() {
            Some(future) => future.as_mut().poll(&mut Context::from_waker(&waker)),
            None => match inner.output.get() {
                Some(output) => return this.finish(output.clone()),
                None => Poll::Pending,
            },
        };
        match polled {
            Poll::Ready(output) => {
                let _ = inner.output.set(output.clone());
                let done = slot.take();
                drop(slot);
                drop(done);
                waker.wake();
                this.finish(output)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<F: Future> Clone for Shared<F> {
    fn clone(&self) -> Shared<F> {
        Shared { inner: self.inner.clone(), place: None }
    }
}

impl<F: Future> Drop for Shared<F> {
    fn drop(&mut self) {
        self.leave();
    }
}

impl<F: Future> std::fmt::Debug for Shared<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").finish()
    }
}
