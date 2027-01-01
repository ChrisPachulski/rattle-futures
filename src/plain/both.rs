//! Several futures at once, in one task: `join_all`, `join` and `select`.
//! This is `../both.rt` without its contracts, for cargo. `oracle/tests/twin.rs` compares the two.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::ready::{EntryWaker, FEW, Ready};

/// A future, or its output once it has finished.
pub(crate) enum Slot<F, T> {
    /// With a waker of its own, unless there are only a few.
    Running(Pin<Box<F>>, Option<EntryWaker>),
    Done(T),
    Taken,
}

impl<F: Future<Output = T>, T> Slot<F, T> {
    pub(crate) fn new(future: F, waker: Option<EntryWaker>) -> Slot<F, T> {
        Slot::Running(Box::pin(future), waker)
    }

    /// Gives a running future a waker of its own.
    fn wake_by(&mut self, entry: EntryWaker) {
        if let Slot::Running(_, waker) = self {
            *waker = Some(entry);
        }
    }

    /// Polls the future if it is still running. Gives `true` if that finished it.
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> bool {
        let polled = match self {
            Slot::Running(future, Some(waker)) => future.as_mut().poll(&mut Context::from_waker(waker.begin())),
            Slot::Running(future, None) => future.as_mut().poll(cx),
            _ => return false,
        };
        match polled {
            Poll::Ready(output) => {
                *self = Slot::Done(output);
                true
            }
            Poll::Pending => false,
        }
    }

    pub(crate) fn is_done(&self) -> bool {
        matches!(self, Slot::Done(_))
    }

    /// The output, if it has finished.
    pub(crate) fn take(&mut self) -> Option<T> {
        match std::mem::replace(self, Slot::Taken) {
            Slot::Done(output) => Some(output),
            _ => None,
        }
    }
}

/// Awaits all futures at once, and gives what they gave in their order.
pub fn join_all<I>(futures: I) -> JoinAll<I::Item>
where
    I: IntoIterator,
    I::Item: Future,
{
    let futures = futures.into_iter();
    let mut slots: Vec<Slot<I::Item, <I::Item as Future>::Output>> = Vec::with_capacity(futures.size_hint().0);
    for future in futures {
        slots.push(Slot::new(future, None));
    }
    let mut ready: Option<Ready> = None;
    if slots.len() > FEW {
        let queue = Ready::new();
        let mut index = 0;
        while index < slots.len() {
            slots[index].wake_by(queue.add(index as u64));
            index += 1;
        }
        ready = Some(queue);
    }
    JoinAll { left: slots.len(), slots, ready, has_started: false }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct JoinAll<F: Future> {
    slots: Vec<Slot<F, F::Output>>,
    left: usize,
    /// Which were woken, if there are more than a few.
    ready: Option<Ready>,
    has_started: bool,
}

/// Nothing in it is pinned but what is in boxes.
impl<F: Future> Unpin for JoinAll<F> {}

impl<F: Future> Future for JoinAll<F> {
    type Output = Vec<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Vec<F::Output>> {
        let this = self.get_mut();
        if let Some(ready) = &mut this.ready {
            ready.start(cx);
        }
        match &mut this.ready {
            Some(ready) if this.has_started => {
                while let Some(key) = ready.next() {
                    if this.slots[key as usize].poll(cx) {
                        this.left -= 1;
                    }
                }
            }
            _ => {
                this.has_started = true;
                let mut index = 0;
                while index < this.slots.len() {
                    if this.slots[index].poll(cx) {
                        this.left -= 1;
                    }
                    index += 1;
                }
            }
        }
        if this.left > 0 {
            return Poll::Pending;
        }
        let slots = std::mem::take(&mut this.slots);
        let mut outputs = Vec::with_capacity(slots.len());
        for mut slot in slots {
            outputs.push(slot.take().expect("every future has finished"));
        }
        Poll::Ready(outputs)
    }
}

/// Awaits two futures at once, and gives both outputs.
pub fn join<A: Future, B: Future>(first: A, second: B) -> Join<A, B> {
    Join { first: Slot::new(first, None), second: Slot::new(second, None) }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Join<A: Future, B: Future> {
    first: Slot<A, A::Output>,
    second: Slot<B, B::Output>,
}

impl<A: Future, B: Future> Unpin for Join<A, B> {}

impl<A: Future, B: Future> Future for Join<A, B> {
    type Output = (A::Output, B::Output);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<(A::Output, B::Output)> {
        let this = self.get_mut();
        this.first.poll(cx);
        this.second.poll(cx);
        if matches!(this.first, Slot::Running(..)) || matches!(this.second, Slot::Running(..)) {
            return Poll::Pending;
        }
        match (this.first.take(), this.second.take()) {
            (Some(first), Some(second)) => Poll::Ready((first, second)),
            _ => panic!("Join polled after completion"),
        }
    }
}

/// One of two values.
#[derive(Debug, Clone)]
pub enum Either<A, B> {
    Left(A),
    Right(B),
}

impl<T> Either<T, T> {
    pub fn into_inner(self) -> T {
        match self {
            Either::Left(value) => value,
            Either::Right(value) => value,
        }
    }
}

/// Awaits whichever of two futures finishes first. Gives its output and the other future, which can go on.
/// The first is asked first each time.
pub fn select<A: Future + Unpin, B: Future + Unpin>(first: A, second: B) -> Select<A, B> {
    Select { both: Some((first, second)) }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
#[derive(Debug)]
pub struct Select<A, B> {
    both: Option<(A, B)>,
}

impl<A: Unpin, B: Unpin> Unpin for Select<A, B> {}

impl<A: Future + Unpin, B: Future + Unpin> Future for Select<A, B> {
    type Output = Either<(A::Output, B), (B::Output, A)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some((mut first, mut second)) = this.both.take() else {
            panic!("cannot poll Select twice");
        };
        if let Poll::Ready(output) = Pin::new(&mut first).poll(cx) {
            return Poll::Ready(Either::Left((output, second)));
        }
        if let Poll::Ready(output) = Pin::new(&mut second).poll(cx) {
            return Poll::Ready(Either::Right((output, first)));
        }
        this.both = Some((first, second));
        Poll::Pending
    }
}
