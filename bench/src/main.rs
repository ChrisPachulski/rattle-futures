//! A fixed workload over rattle_futures. It prints `<name> <iterations> <total_nanos> <checksum>`. The
//! checksum depends on every result, so two compilers that built this correctly print the same one.

mod support;

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Instant;

use rattle_futures::future::join_all;
use rattle_futures::{FutureExt, StreamExt, stream};

use crate::support::{Checksum, report};

struct Count(AtomicU64);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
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

/// Lets the other tasks run `turns` times.
async fn wait(turns: u64) {
    let mut left = turns;
    std::future::poll_fn(move |cx: &mut Context<'_>| {
        if left == 0 {
            return Poll::Ready(());
        }
        left -= 1;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

fn main() {
    const ROUNDS: usize = 200;
    let mut checksum = Checksum::new();
    let start = Instant::now();
    for round in 0..ROUNDS as u64 {
        let joined = join_all((0..50u64).map(|i| async move {
            wait(i * round % 7).await;
            i * round
        }));
        for value in block_on(joined) {
            checksum.add(value);
        }

        let work = stream::iter(0..40u64).map(|i| async move {
            wait(i % 5).await;
            i + round
        });
        let chained = work.buffered(4).chain(stream::unfold(3u64, |n| async move {
            wait(n).await;
            if n == 0 { None } else { Some((n, n - 1)) }
        }));
        let all: Vec<u64> = block_on(chained.collect());
        for value in all {
            checksum.add(value);
        }

        let shared = async move {
            wait(3).await;
            format!("round {}", round)
        }
        .boxed()
        .shared();
        for text in block_on(join_all([shared.clone(), shared.clone()])) {
            checksum.add_bytes(text.as_bytes());
        }
        checksum.add(u64::from(shared.ptr_eq(&shared.clone())));
    }
    report("futures", ROUNDS, start.elapsed(), checksum);
}
