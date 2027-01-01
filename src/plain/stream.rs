//! Streams: iterators whose next item may have to be waited for.
//! This is `../stream.rt` without its contracts, for cargo. `oracle/tests/twin.rs` compares the two.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::add::add;
use crate::both::Slot;
use crate::ready::{FEW, Ready};

/// Gives items one after the other.
pub trait Stream {
    type Item;

    /// `None` is the end.
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>>;
}

impl<S: Stream + Unpin + ?Sized> Stream for &mut S {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        Pin::new(&mut **self.get_mut()).poll_next(cx)
    }
}

impl<S: Stream + Unpin + ?Sized> Stream for Box<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        Pin::new(&mut **self.get_mut()).poll_next(cx)
    }
}

impl<S: Stream> Stream for Pin<Box<S>> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        self.get_mut().as_mut().poll_next(cx)
    }
}

/// What can be done with any stream.
pub trait StreamExt: Stream {
    /// The next item, or `None` at the end.
    fn next(&mut self) -> Next<'_, Self>
    where
        Self: Unpin,
    {
        Next { stream: self }
    }

    fn map<T, F>(self, change: F) -> Map<Self, F>
    where
        F: FnMut(Self::Item) -> T,
        Self: Sized,
    {
        Map { stream: Box::pin(self), change }
    }

    /// Goes on with `next` at the end.
    fn chain<S>(self, next: S) -> Chain<Self, S>
    where
        S: Stream<Item = Self::Item>,
        Self: Sized,
    {
        Chain { first: Some(Box::pin(self)), second: Box::pin(next) }
    }

    /// Awaits up to `limit` of the futures that this gives at once, and gives their outputs in order.
    /// With a limit of 0 nothing ever comes.
    fn buffered(self, limit: usize) -> Buffered<Self>
    where
        Self::Item: Future,
        Self: Sized,
    {
        let ready = if limit > FEW { Some(Ready::new()) } else { None };
        Buffered { stream: Some(Box::pin(self)), limit, first: 0, slots: VecDeque::new(), ready }
    }

    /// All items.
    fn collect<C>(self) -> Collect<Self, C>
    where
        C: Default + Extend<Self::Item>,
        Self: Sized,
    {
        Collect { stream: Box::pin(self), all: C::default() }
    }
}

impl<S: Stream + ?Sized> StreamExt for S {}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Next<'a, S: ?Sized> {
    stream: &'a mut S,
}

impl<S: Stream + Unpin + ?Sized> Future for Next<'_, S> {
    type Output = Option<S::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        Pin::new(&mut *self.get_mut().stream).poll_next(cx)
    }
}

#[must_use = "streams do nothing unless polled"]
pub struct Map<S, F> {
    stream: Pin<Box<S>>,
    change: F,
}

impl<S, F> Unpin for Map<S, F> {}

impl<T, S: Stream, F: FnMut(S::Item) -> T> Stream for Map<S, F> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();
        match this.stream.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some((this.change)(item))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[must_use = "streams do nothing unless polled"]
pub struct Chain<A, B> {
    first: Option<Pin<Box<A>>>,
    second: Pin<Box<B>>,
}

impl<A: Stream, B: Stream<Item = A::Item>> Stream for Chain<A, B> {
    type Item = A::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<A::Item>> {
        let this = self.get_mut();
        if let Some(first) = &mut this.first {
            match first.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => return Poll::Ready(Some(item)),
                Poll::Ready(None) => {}
                Poll::Pending => return Poll::Pending,
            }
            this.first = None;
        }
        this.second.as_mut().poll_next(cx)
    }
}

#[must_use = "streams do nothing unless polled"]
pub struct Buffered<S: Stream>
where
    S::Item: Future,
{
    /// Until its end.
    stream: Option<Pin<Box<S>>>,
    limit: usize,
    /// The key of the first slot. The others follow without a gap.
    first: u64,
    slots: VecDeque<Slot<S::Item, <S::Item as Future>::Output>>,
    /// Which were woken, if there can be more than a few.
    ready: Option<Ready>,
}

impl<S: Stream> Unpin for Buffered<S> where S::Item: Future {}

impl<S: Stream> Stream for Buffered<S>
where
    S::Item: Future,
{
    type Item = <S::Item as Future>::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match &mut this.ready {
            Some(ready) => {
                ready.start(cx);
                while let Some(key) = ready.next() {
                    // One that is gone may still have been woken.
                    if key >= this.first {
                        this.slots[(key - this.first) as usize].poll(cx);
                    }
                }
            }
            None => {
                let mut index = 0;
                while index < this.slots.len() {
                    this.slots[index].poll(cx);
                    index += 1;
                }
            }
        }
        while this.slots.len() < this.limit {
            let polled = match &mut this.stream {
                Some(stream) => stream.as_mut().poll_next(cx),
                None => break,
            };
            match polled {
                Poll::Ready(Some(future)) => {
                    let key = this.first + this.slots.len() as u64;
                    let waker = match &this.ready {
                        Some(ready) => Some(ready.add(key)),
                        None => None,
                    };
                    let mut slot = Slot::new(future, waker);
                    slot.poll(cx);
                    this.slots.push_back(slot);
                }
                Poll::Ready(None) => this.stream = None,
                Poll::Pending => break,
            }
        }
        let is_done = match this.slots.front() {
            Some(slot) => slot.is_done(),
            None => false,
        };
        if is_done {
            this.first += 1;
            let output = match this.slots.pop_front() {
                Some(mut slot) => slot.take(),
                None => None,
            };
            return Poll::Ready(output);
        }
        if this.slots.is_empty() && this.stream.is_none() {
            return Poll::Ready(None);
        }
        Poll::Pending
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Collect<S, C> {
    stream: Pin<Box<S>>,
    all: C,
}

impl<S, C> Unpin for Collect<S, C> {}

impl<S: Stream, C: Default + Extend<S::Item>> Future for Collect<S, C> {
    type Output = C;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<C> {
        let this = self.get_mut();
        loop {
            match this.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => add(&mut this.all, item),
                Poll::Ready(None) => return Poll::Ready(std::mem::take(&mut this.all)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// The items of an iterator, all ready.
pub fn iter<I: IntoIterator>(items: I) -> Iter<I::IntoIter> {
    Iter { items: items.into_iter() }
}

#[derive(Clone, Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct Iter<I> {
    items: I,
}

impl<I> Unpin for Iter<I> {}

impl<I: Iterator> Stream for Iter<I> {
    type Item = I::Item;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<I::Item>> {
        Poll::Ready(self.get_mut().items.next())
    }
}

/// One item, which `future` gives.
pub fn once<F: Future>(future: F) -> Once<F> {
    Once { future: Some(Box::pin(future)) }
}

#[must_use = "streams do nothing unless polled"]
pub struct Once<F> {
    future: Option<Pin<Box<F>>>,
}

impl<F: Future> Stream for Once<F> {
    type Item = F::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<F::Output>> {
        let this = self.get_mut();
        let output = match &mut this.future {
            Some(future) => match future.as_mut().poll(cx) {
                Poll::Ready(output) => output,
                Poll::Pending => return Poll::Pending,
            },
            None => return Poll::Ready(None),
        };
        this.future = None;
        Poll::Ready(Some(output))
    }
}

/// Never gives anything, not even the end.
pub fn pending<T>() -> Pending<T> {
    Pending { _item: std::marker::PhantomData }
}

#[derive(Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct Pending<T> {
    _item: std::marker::PhantomData<fn() -> T>,
}

impl<T> Stream for Pending<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<T>> {
        Poll::Pending
    }
}

/// Asks `poll` for each item.
pub fn poll_fn<T, F: FnMut(&mut Context<'_>) -> Poll<Option<T>>>(poll: F) -> PollFn<F> {
    PollFn { poll }
}

#[must_use = "streams do nothing unless polled"]
pub struct PollFn<F> {
    poll: F,
}

impl<F> Unpin for PollFn<F> {}

impl<T, F: FnMut(&mut Context<'_>) -> Poll<Option<T>>> Stream for PollFn<F> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        (self.get_mut().poll)(cx)
    }
}

/// Calls `step` with a state for an item and the next state, until it gives `None`.
pub fn unfold<T, F, Fut, Item>(state: T, step: F) -> Unfold<T, F, Fut>
where
    F: FnMut(T) -> Fut,
    Fut: Future<Output = Option<(Item, T)>>,
{
    Unfold { state: Some(state), step, running: None }
}

#[must_use = "streams do nothing unless polled"]
pub struct Unfold<T, F, Fut> {
    state: Option<T>,
    step: F,
    running: Option<Pin<Box<Fut>>>,
}

impl<T, F, Fut> Unpin for Unfold<T, F, Fut> {}

impl<T, F, Fut, Item> Stream for Unfold<T, F, Fut>
where
    F: FnMut(T) -> Fut,
    Fut: Future<Output = Option<(Item, T)>>,
{
    type Item = Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        let this = self.get_mut();
        if let Some(state) = this.state.take() {
            this.running = Some(Box::pin((this.step)(state)));
        }
        let output = match &mut this.running {
            Some(running) => match running.as_mut().poll(cx) {
                Poll::Ready(output) => output,
                Poll::Pending => return Poll::Pending,
            },
            None => panic!("Unfold must not be polled after it returned `Poll::Ready(None)`"),
        };
        this.running = None;
        match output {
            Some((item, state)) => {
                this.state = Some(state);
                Poll::Ready(Some(item))
            }
            None => Poll::Ready(None),
        }
    }
}
