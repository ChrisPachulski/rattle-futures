//! The same as `../../src/main.rs`, for futures-util itself:
//! `bench_futures WHAT ROUNDS`: each round runs one kind of future or stream many times. It prints the median and the
//! least nanoseconds of a round, and a sum of the outputs, which is the same for all programs.

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Instant;

use futures_util::future::{Either, join, join_all, select};
use futures_util::stream::{self, StreamExt};

struct Count(AtomicU64);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// Polls `future` until it is done.
fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Count(AtomicU64::new(0))));
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return output;
        }
    }
}

/// Is pending `turns` times, and then gives `value`.
struct After {
    turns: u64,
    value: u64,
}

impl Future for After {
    type Output = u64;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u64> {
        if self.turns == 0 {
            return Poll::Ready(self.value);
        }
        self.turns -= 1;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

fn after(turns: u64, value: u64) -> After {
    After { turns, value }
}

fn round(what: &str) -> u64 {
    let mut sum = 0u64;
    let mut add = |value: u64| sum = sum.rotate_left(5).wrapping_add(value);
    match what {
        "join" => {
            for i in 0..20_000 {
                let (a, b) = block_on(join(after(i % 4, i), after(i % 3, i + 1)));
                add(a ^ b);
            }
        }
        "select" => {
            for i in 0..20_000 {
                add(match block_on(select(after(i % 4, i), after(i % 3, i + 1))) {
                    Either::Left((value, _)) => value,
                    Either::Right((value, _)) => value,
                });
            }
        }
        "join_all-10" => {
            for i in 0..2_000 {
                block_on(join_all((0..10).map(|n| after((n + i) % 5, n)))).into_iter().for_each(&mut add);
            }
        }
        "join_all-1000" => {
            for i in 0..20 {
                block_on(join_all((0..1000).map(|n| after((n + i) % 5, n)))).into_iter().for_each(&mut add);
            }
        }
        "buffered-4" | "buffered-100" => {
            let limit = if what == "buffered-4" { 4 } else { 100 };
            let outputs: Vec<u64> = block_on(stream::iter(0..20_000).map(|n| after(n % 5, n)).buffered(limit).collect());
            outputs.into_iter().for_each(&mut add);
        }
        "items" => {
            let items = stream::iter(0..100_000u64).map(|n| n * 3).chain(stream::iter(0..100_000));
            let mut items = pin!(items);
            block_on(async {
                while let Some(n) = items.next().await {
                    add(n);
                }
            });
        }
        _ => panic!("unknown: {what}"),
    }
    sum
}

fn main() {
    let arguments: Vec<String> = std::env::args().collect();
    let what = arguments[1].as_str();
    let rounds: usize = arguments[2].parse().expect("how many rounds");
    let mut sum = round(what);
    let mut times: Vec<u64> = Vec::new();
    for _ in 0..rounds {
        let start = Instant::now();
        let found = round(what);
        times.push(start.elapsed().as_nanos() as u64);
        sum = sum.wrapping_add(found);
    }
    times.sort();
    println!("{} {} {sum:016x}", times[rounds / 2], times[0]);
}
