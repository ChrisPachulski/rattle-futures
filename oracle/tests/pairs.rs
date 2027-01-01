//! `join` and `select`, next to those of futures-util.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use oracle_futures::{Rng, report, seed};

/// Is pending some times, and writes down each poll and its drop.
struct Step {
    name: u8,
    turns: usize,
    log: Arc<Mutex<Vec<String>>>,
}

impl Future for Step {
    type Output = u8;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<u8> {
        self.log.lock().unwrap().push(format!("poll {}", self.name));
        if self.turns == 0 {
            return Poll::Ready(self.name);
        }
        self.turns -= 1;
        Poll::Pending
    }
}

impl Drop for Step {
    fn drop(&mut self) {
        self.log.lock().unwrap().push(format!("drop {}", self.name));
    }
}

fn panicked<T>(work: impl FnOnce() -> T) -> String {
    match catch_unwind(AssertUnwindSafe(work)) {
        Ok(_) => "no panic".into(),
        Err(e) => match e.downcast_ref::<&str>() {
            Some(text) => text.to_string(),
            None => e.downcast_ref::<String>().cloned().unwrap_or_default(),
        },
    }
}

macro_rules! program {
    ($name:ident, $f:ident) => {
        fn $name(turns: [usize; 3], polls: usize, again: bool) -> Vec<String> {
            use $f::future::{Either, join, select};
            let log = Arc::new(Mutex::new(Vec::new()));
            let write = |text: String| log.lock().unwrap().push(text);
            let step = |name: usize| Step { name: name as u8, turns: turns[name], log: log.clone() };
            let mut cx = Context::from_waker(Waker::noop());

            // A `select` whose loser goes on, next to a third.
            let mut both = select(step(0), step(1));
            for _ in 0..polls {
                let Poll::Ready(winner) = Pin::new(&mut both).poll(&mut cx) else {
                    write("pending".into());
                    continue;
                };
                let (output, other) = match winner {
                    Either::Left((output, other)) => (format!("left {output}"), other),
                    Either::Right((output, other)) => (format!("right {output}"), other),
                };
                write(output);
                if again {
                    write(panicked(|| Pin::new(&mut both).poll(&mut cx).is_ready()));
                }
                let mut rest = Box::pin(join(other, step(2)));
                for _ in 0..polls {
                    if let Poll::Ready(outputs) = rest.as_mut().poll(&mut cx) {
                        write(format!("{outputs:?}"));
                        if again {
                            let text = panicked(|| rest.as_mut().poll(&mut cx).is_ready());
                            write(format!("panics {}", text != "no panic"));
                        }
                        break;
                    }
                    write("pending".into());
                }
                break;
            }
            drop(both);
            Arc::into_inner(log).unwrap().into_inner().unwrap()
        }
    };
}

program!(real, futures_util);
program!(ours, rattle_futures);

/// When a future that gave its output is dropped isn't promised, so those lines are left out.
fn without_drops(log: Vec<String>) -> Vec<String> {
    log.into_iter().filter(|line| !line.starts_with("drop")).collect()
}

#[test]
fn pairs() {
    std::panic::set_hook(Box::new(|_| {}));
    let s = seed() ^ 70;
    let mut r = Rng(s);
    let (n, mut steps) = (60_000, 0);
    for _ in 0..n {
        let turns = [r.below(5), r.below(5), r.below(5)];
        let (polls, again) = (r.below(8), r.below(4) == 0);
        let (a, b) = (real(turns, polls, again), ours(turns, polls, again));
        // Each is dropped once all the same.
        for log in [&a, &b] {
            let drops = |name: &str| log.iter().filter(|line| *line == name).count();
            assert!(drops("drop 0") == 1 && drops("drop 1") == 1 && drops("drop 2") <= 1);
        }
        let (a, b) = (without_drops(a), without_drops(b));
        assert_eq!(a, b, "{turns:?} {polls} {again}");
        steps += a.len();
    }
    let _ = std::panic::take_hook();
    report("futures pairs", s, n, &format!("steps={steps}"));
}
