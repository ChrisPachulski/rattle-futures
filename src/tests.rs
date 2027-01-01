use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use crate::future::{self, Either, FutureExt, join, join_all, select};
use crate::stream::{self, StreamExt};

/// Counts how often it is woken.
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn counter() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count(AtomicUsize::new(0)));
    (count.clone(), Waker::from(count))
}

/// Polls `future` until it is done. Every pending poll must have woken the task.
fn run<F: Future>(future: F) -> F::Output {
    let (count, waker) = counter();
    let mut future = pin!(future);
    for woken in 0..100_000 {
        assert_eq!(count.0.load(Ordering::SeqCst) >= woken, true, "never woken");
        if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return output;
        }
    }
    panic!("does not finish");
}

/// Is pending `turns` times, then gives `value`.
struct After<T> {
    turns: usize,
    value: Option<T>,
}

impl<T: Unpin> Future for After<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        if self.turns > 0 {
            self.turns -= 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(self.value.take().unwrap())
    }
}

fn after<T>(turns: usize, value: T) -> After<T> {
    After {
        turns,
        value: Some(value),
    }
}

/// Opens once, which any number of tasks can wait for.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<(bool, Vec<Waker>)>>);

impl Gate {
    fn open(&self) {
        let waiting = {
            let mut state = self.0.lock().unwrap();
            state.0 = true;
            std::mem::take(&mut state.1)
        };
        for waker in waiting {
            waker.wake();
        }
    }
}

impl Future for Gate {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.0.lock().unwrap();
        if state.0 {
            return Poll::Ready(());
        }
        state.1.push(cx.waker().clone());
        Poll::Pending
    }
}

/// Counts the polls of a future.
struct Counted<F>(F, Arc<AtomicUsize>);

impl<F: Future + Unpin> Future for Counted<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.1.fetch_add(1, Ordering::SeqCst);
        Pin::new(&mut self.0).poll(cx)
    }
}

/// Among many futures, a poll reaches only those that were woken.
#[test]
fn many_futures_are_polled_only_when_woken() {
    for is_stream in [false, true] {
        let gates: Vec<Gate> = (0..500).map(|_| Gate::default()).collect();
        let polls = Arc::new(AtomicUsize::new(0));
        let futures: Vec<Counted<Gate>> = gates.iter().map(|gate| Counted(gate.clone(), polls.clone())).collect();
        let mut all: future::BoxFuture<'static, usize> = if is_stream {
            async move { stream::iter(futures).buffered(500).collect::<Vec<()>>().await.len() }.boxed()
        } else {
            async move { join_all(futures).await.len() }.boxed()
        };
        let (_, waker) = counter();
        let mut cx = Context::from_waker(&waker);
        assert!(all.as_mut().poll(&mut cx).is_pending());
        for gate in gates[1..].iter().rev() {
            gate.open();
            assert!(all.as_mut().poll(&mut cx).is_pending());
        }
        gates[0].open();
        assert_eq!(all.as_mut().poll(&mut cx), Poll::Ready(500));
        assert_eq!(polls.load(Ordering::SeqCst), 1000);
    }
}

/// A shared future that polls a clone of itself finds it busy. futures-util 0.3.34 hangs there.
#[test]
fn a_shared_future_can_meet_its_own_clone() {
    let slot: Arc<Mutex<Option<future::Shared<future::BoxFuture<'static, u8>>>>> = Arc::default();
    let of_future = slot.clone();
    let shared = std::future::poll_fn(move |cx| {
        let clone = of_future.lock().unwrap().take();
        match clone {
            Some(mut clone) => {
                assert!(Pin::new(&mut clone).poll(cx).is_pending());
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            None => Poll::Ready(9),
        }
    })
    .boxed()
    .shared();
    *slot.lock().unwrap() = Some(shared.clone());
    assert_eq!(run(shared), 9);
}

/// A future that is always ready to go on doesn't keep the task from its thread.
#[test]
fn a_future_that_wakes_itself_lets_go() {
    let (count, waker) = counter();
    let mut all = join_all((0..100).map(|_| after(usize::MAX, ())));
    for turn in 1..50 {
        assert!(Pin::new(&mut all).poll(&mut Context::from_waker(&waker)).is_pending());
        assert!(count.0.load(Ordering::SeqCst) >= turn);
    }
}

#[test]
fn join_all_keeps_the_order() {
    let futures = (0..40usize).map(|i| after(i * 7 % 5, i));
    assert_eq!(run(join_all(futures)), (0..40).collect::<Vec<usize>>());
    assert_eq!(run(join_all(Vec::<After<u8>>::new())), Vec::<u8>::new());
}

#[test]
fn two_futures_at_once() {
    assert_eq!(run(join(after(3, 'a'), after(1, "b"))), ('a', "b"));
    // The other one goes on.
    let Either::Right((output, other)) = run(select(after(3, 'a'), after(1, "b"))) else {
        panic!("the second is faster");
    };
    assert_eq!((output, other.turns), ("b", 1));
    assert_eq!(run(other), 'a');
    // The first is asked first.
    assert!(matches!(run(select(after(1, 1), after(1, 2))), Either::Left((1, _))));
    assert_eq!(Either::<u8, u8>::Right(4).into_inner(), 4);
}

#[test]
fn buffered_keeps_the_order_and_the_limit() {
    let running = Arc::new(Mutex::new((0usize, 0usize)));
    let start = |i: usize| {
        let running = running.clone();
        async move {
            {
                let mut now = running.lock().unwrap();
                now.0 += 1;
                now.1 = now.1.max(now.0);
            }
            after(i * 5 % 7, ()).await;
            running.lock().unwrap().0 -= 1;
            i
        }
    };
    let out: Vec<usize> = run(stream::iter(0..30usize).map(start).buffered(4).collect());
    assert_eq!(out, (0..30).collect::<Vec<usize>>());
    assert_eq!(*running.lock().unwrap(), (0, 4));
}

#[test]
fn streams_end_to_end() {
    let counted = stream::unfold(1u32, |n| async move {
        after(1, ()).await;
        if n < 4 { Some((n, n + 1)) } else { None }
    });
    let all = stream::once(async { 0u32 })
        .chain(counted)
        .chain(stream::iter([9, 8]));
    assert_eq!(run(all.collect::<Vec<u32>>()), vec![0, 1, 2, 3, 9, 8]);

    let mut left = 2;
    let mut polled = stream::poll_fn(move |_cx| {
        left -= 1;
        Poll::Ready(if left >= 0 { Some(left) } else { None })
    });
    assert_eq!(run(polled.next()), Some(1));
    assert_eq!(run(polled.next()), Some(0));
    assert_eq!(run(polled.next()), None);

    let (count, waker) = counter();
    let mut open = stream::iter([1u8]).chain(stream::pending());
    assert_eq!(run(open.next()), Some(1));
    let mut next = open.next();
    let polled = Pin::new(&mut next).poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
    assert_eq!(count.0.load(Ordering::SeqCst), 0);
    let mut never = future::pending::<u8>();
    assert!(
        Pin::new(&mut never)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
}

#[test]
fn a_shared_future_runs_once_and_wakes_every_clone() {
    let runs = Arc::new(AtomicUsize::new(0));
    let gate = Gate::default();
    let (inner_runs, inner_gate) = (runs.clone(), gate.clone());
    let first = async move {
        inner_runs.fetch_add(1, Ordering::SeqCst);
        inner_gate.await;
        String::from("done")
    }
    .boxed()
    .shared();
    let second = first.clone();
    let other = async { String::new() }.boxed().shared();
    assert!(first.ptr_eq(&second) && !first.ptr_eq(&other));

    let ((count_1, waker_1), (count_2, waker_2)) = (counter(), counter());
    let (mut first, mut second) = (first, second);
    assert!(
        Pin::new(&mut first)
            .poll(&mut Context::from_waker(&waker_1))
            .is_pending()
    );
    assert!(
        Pin::new(&mut second)
            .poll(&mut Context::from_waker(&waker_2))
            .is_pending()
    );
    gate.open();
    assert_eq!(count_1.0.load(Ordering::SeqCst), 1);
    assert_eq!(count_2.0.load(Ordering::SeqCst), 1);
    assert_eq!(run(second), "done");
    assert_eq!(run(first.clone()), "done");
    assert_eq!(run(first), "done");
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn an_output_passes_through_catch_unwind_without_a_wrapper() {
    assert_eq!(run(after(2, 5u8).catch_unwind()).unwrap(), 5);
}

/// In Rattle a panic ends the program, so there is nothing to catch. Nor is its `AssertUnwindSafe` a future.
#[cfg(panic = "unwind")]
#[test]
fn an_output_passes_through_catch_unwind() {
    let out = run(std::panic::AssertUnwindSafe(after(2, 5u8)).catch_unwind());
    assert_eq!(out.unwrap(), 5);
    let loud = async {
        after(1, ()).await;
        if true {
            panic!("on purpose");
        }
    };
    assert_eq!(*run(loud.catch_unwind()).unwrap_err().downcast_ref::<&str>().unwrap(), "on purpose");
}
