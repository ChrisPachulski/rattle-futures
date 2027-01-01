//! The same futures and streams on both crates, driven by the same events in the same order.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use oracle_futures::*;

/// Something that opens once, for which any number of tasks can wait.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<(bool, Vec<Waker>)>>);

impl Gate {
    fn open(&self) {
        let wakers = {
            let mut inner = self.0.lock().unwrap();
            inner.0 = true;
            std::mem::take(&mut inner.1)
        };
        wakers.into_iter().for_each(Waker::wake);
    }
}

impl Future for Gate {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut inner = self.0.lock().unwrap();
        if inner.0 {
            return Poll::Ready(());
        }
        inner.1.push(cx.waker().clone());
        Poll::Pending
    }
}

struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A task that is polled only after it was woken, as a runtime does it.
struct Task<'a> {
    future: Option<Pin<Box<dyn Future<Output = ()> + 'a>>>,
    woken: Arc<Flag>,
}

impl<'a> Task<'a> {
    fn new(future: impl Future<Output = ()> + 'a) -> Task<'a> {
        Task { future: Some(Box::pin(future)), woken: Arc::new(Flag(AtomicBool::new(true))) }
    }

    fn run(&mut self) {
        while self.woken.0.swap(false, Ordering::SeqCst) {
            let Some(future) = &mut self.future else { return };
            let waker = Waker::from(self.woken.clone());
            if future.as_mut().poll(&mut Context::from_waker(&waker)).is_ready() {
                self.future = None;
            }
        }
    }
}

type Log = Arc<Mutex<Vec<String>>>;

/// Starts tasks that write to a log, then opens the gates one after the other. After each, what
/// was logged and which tasks are over is noted.
fn drive(tasks: Vec<Task<'_>>, log: &Log, gates: &[Gate], order: &[usize]) -> Vec<String> {
    let mut tasks = tasks;
    let mut out = Vec::new();
    let mut step = |tasks: &mut Vec<Task<'_>>| {
        tasks.iter_mut().for_each(Task::run);
        let over: Vec<bool> = tasks.iter().map(|t| t.future.is_none()).collect();
        out.push(format!("{:?} {over:?}", std::mem::take(&mut *log.lock().unwrap())));
    };
    step(&mut tasks);
    for at in order {
        gates[*at].open();
        step(&mut tasks);
    }
    out
}

/// What one round does. Item `i` waits for gate `waits[i]`, or for nothing.
struct Plan {
    gates: usize,
    order: Vec<usize>,
    waits: Vec<Option<usize>>,
    limit: usize,
    split: usize,
    extra: usize,
}

fn plan(r: &mut Rng) -> Plan {
    let gates = 1 + r.below(12);
    let mut order: Vec<usize> = (0..gates).collect();
    for i in (1..gates).rev() {
        order.swap(i, r.below(i + 1));
    }
    if r.below(3) == 0 {
        order.truncate(r.below(gates + 1));
    }
    let count = if r.below(8) == 0 { 25 + r.below(20) } else { r.below(12) };
    let waits: Vec<Option<usize>> = (0..count).map(|_| (r.below(3) != 0).then(|| r.below(gates))).collect();
    Plan { gates, order, split: r.below(count + 1), waits, limit: 1 + r.below(6), extra: r.below(4) }
}

/// A round written against either crate, as `$f`.
macro_rules! round {
    ($name:ident, $f:ident, $pin:path) => {
        fn $name(p: &Plan) -> Vec<String> {
            use $f::future::{BoxFuture, FutureExt, Shared, join_all};
            use $f::stream::{self, StreamExt};

            let gates: Vec<Gate> = (0..p.gates).map(|_| Gate::default()).collect();
            let log: Log = Log::default();
            let running = Arc::new(AtomicUsize::new(0));
            let write = |text: String| log.lock().unwrap().push(text);
            let item = |i: usize| {
                let (gate, running) = (p.waits[i].map(|g| gates[g].clone()), running.clone());
                async move {
                    let now = running.fetch_add(1, Ordering::SeqCst);
                    if let Some(gate) = gate {
                        gate.await;
                    }
                    running.fetch_sub(1, Ordering::SeqCst);
                    (i, now)
                }
            };
            let last = gates[p.gates - 1].clone();
            let mut tasks = Vec::new();

            let joined = join_all((0..p.waits.len()).map(item));
            tasks.push(Task::new(async { write(format!("joined {:?}", joined.await.iter().map(|x| x.0).collect::<Vec<_>>())) }));

            tasks.push(Task::new(async {
                let mut items = $pin(stream::iter(0..p.waits.len()).map(item).buffered(p.limit));
                while let Some(x) = items.next().await {
                    write(format!("buffered {} {}", x.0, running.load(Ordering::SeqCst) <= p.waits.len() + p.limit));
                }
                write("buffered all".into());
            }));

            tasks.push(Task::new(async {
                let steps = stream::unfold(0, |i| async move { if i >= p.split { None } else { Some((item(i).await.0, i + 1)) } });
                let one = stream::once(last.clone().map_to(77));
                let rest = stream::iter(p.split..p.waits.len());
                let mut left = p.extra;
                let polled = stream::poll_fn(move |_| Poll::Ready(left.checked_sub(1).inspect(|l| left = *l)));
                let mut all = $pin(steps.chain(one).chain(rest).chain(polled));
                while let Some(x) = all.next().await {
                    write(format!("chained {x}"));
                }
                write("chained all".into());
                let mut never = stream::iter([1]).chain(stream::pending());
                while let Some(x) = never.next().await {
                    write(format!("open {x}"));
                }
            }));

            let runs = Arc::new(AtomicUsize::new(0));
            let shared: Shared<BoxFuture<'static, String>> = {
                let (runs, first) = (runs.clone(), gates[0].clone());
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    first.await;
                    "shared".to_string()
                }
                .boxed()
                .shared()
            };
            for n in 0..3 {
                let (one, again) = (shared.clone(), shared.clone());
                let gate = gates[n % p.gates].clone();
                let (write, runs) = (&write, runs.clone());
                assert!(one.ptr_eq(&again));
                tasks.push(Task::new(async move {
                    if n == 2 {
                        gate.await;
                    }
                    write(format!("{n} {}", one.await));
                    write(format!("{n} again {} {}", again.await, runs.load(Ordering::SeqCst)));
                }));
            }
            drop(shared);
            drive(tasks, &log, &gates, &p.order)
        }
    };
}

/// `map` for the one place that needs it, so that neither crate's is used.
trait MapTo: Future + Sized {
    async fn map_to<T>(self, value: T) -> T {
        self.await;
        value
    }
}

impl MapTo for Gate {}

round!(real, futures_util, Box::pin);
// The real streams are not `Unpin` when a future in them is not. These always are.
round!(ours, rattle_futures, std::convert::identity);

#[test]
fn rounds() {
    let s = seed() ^ 50;
    let mut r = Rng(s);
    let (n, mut steps, mut finished) = (40_000, 0, 0);
    for _ in 0..n {
        let p = plan(&mut r);
        let (a, b) = (real(&p), ours(&p));
        assert_eq!(a, b);
        steps += a.len();
        finished += a.last().unwrap().matches("true").count();
    }
    assert!(finished > 0);
    report("futures rounds", s, n, &format!("steps={steps} finished_tasks={finished}"));
}

/// Clones polled from many threads all get the output, and the future runs once.
#[test]
fn shared_between_threads() {
    use rattle_futures::FutureExt;
    let n = 2_000;
    for _ in 0..n {
        let runs = Arc::new(AtomicUsize::new(0));
        let gate = Gate::default();
        let (inner, wait) = (runs.clone(), gate.clone());
        let shared = async move {
            inner.fetch_add(1, Ordering::SeqCst);
            wait.await;
            5
        }
        .boxed()
        .shared();
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let shared = shared.clone();
                std::thread::spawn(move || block_on(shared))
            })
            .collect();
        gate.open();
        for thread in threads {
            assert_eq!(thread.join().unwrap(), 5);
        }
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }
    report("futures shared between threads", 0, n, "");
}

/// Each clone wakes the task that polled it last, and one that comes after the end needs no waker.
#[test]
fn shared_wakes_the_task_that_polled_last() {
    macro_rules! check {
        ($f:ident) => {{
            use $f::future::FutureExt;
            let flag = || Arc::new(Flag(AtomicBool::new(false)));
            let (moved, last, other) = (flag(), flag(), flag());
            let gate = Gate::default();
            let mut first = gate.clone().boxed().shared();
            let (mut second, mut late) = (first.clone(), first.clone());
            for woken in [&moved, &moved, &last, &last] {
                let waker = Waker::from(woken.clone());
                assert!(Pin::new(&mut first).poll(&mut Context::from_waker(&waker)).is_pending());
            }
            let waker = Waker::from(other.clone());
            assert!(Pin::new(&mut second).poll(&mut Context::from_waker(&waker)).is_pending());
            gate.open();
            let woken = [&moved, &last, &other].map(|flag| flag.0.load(Ordering::SeqCst));
            let mut ready = Vec::new();
            for shared in [&mut first, &mut second, &mut late] {
                ready.push(Pin::new(shared).poll(&mut Context::from_waker(Waker::noop())).is_ready());
            }
            (woken, ready)
        }};
    }
    let (real, ours) = (check!(futures_util), check!(rattle_futures));
    assert_eq!(real, ours);
    assert_eq!(ours, ([false, true, true], vec![true, true, true]));
}

/// What the rounds don't reach: futures and streams that are over, or can't begin.
#[test]
fn edges() {
    macro_rules! check {
        ($f:ident) => {{
            use $f::future::{FutureExt, join_all};
            use $f::stream::{self, StreamExt};
            fn once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
                Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
            }
            /// Polls again as long as the task was woken meanwhile.
            fn settled<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
                let woken = Arc::new(Flag(AtomicBool::new(true)));
                let waker = Waker::from(woken.clone());
                while woken.0.swap(false, Ordering::SeqCst) {
                    if let Poll::Ready(output) = Pin::new(&mut *future).poll(&mut Context::from_waker(&waker)) {
                        return Poll::Ready(output);
                    }
                }
                Poll::Pending
            }
            fn caught<T: std::fmt::Debug>(work: impl FnOnce() -> T) -> String {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
                    Ok(value) => format!("{value:?}"),
                    Err(e) => match e.downcast_ref::<&str>() {
                        Some(text) => format!("panicked: {text}"),
                        None => format!("panicked: {}", e.downcast_ref::<String>().unwrap()),
                    },
                }
            }
            let mut out: Vec<String> = Vec::new();

            // A clone that gave its output, and one that didn't.
            let mut first = async { 5 }.boxed().shared();
            let mut second = first.clone();
            out.push(format!("{:?} {}", first.peek(), first.ptr_eq(&second)));
            out.push(format!("{:?}", once(&mut first)));
            out.push(format!("{:?} {:?} {}", first.peek(), second.peek(), first.ptr_eq(&second)));
            out.push(caught(|| once(&mut first)));
            out.push(caught(|| once(&mut first.clone())));
            out.push(format!("{:?} {}", once(&mut second), first.ptr_eq(&second)));

            let mut none = Box::pin(stream::iter([async { 1 }]).buffered(0));
            out.push(format!("{:?}", once(&mut none.next())));
            let mut ended = Box::pin(stream::unfold(0, |n| async move { (n < 1).then_some((n, n + 1)) }));
            out.push(format!("{:?} {:?}", once(&mut ended.next()), once(&mut ended.next())));
            out.push(caught(|| once(&mut ended.next())));
            let mut ended = Box::pin(stream::once(async { 1 }));
            out.push(format!("{:?} {:?} {:?}", once(&mut ended.next()), once(&mut ended.next()), once(&mut ended.next())));
            let mut ended = Box::pin(stream::iter([async { 1 }]).buffered(3));
            out.push(format!("{:?} {:?} {:?}", once(&mut ended.next()), once(&mut ended.next()), once(&mut ended.next())));
            let empty: Vec<std::future::Ready<u8>> = Vec::new();
            out.push(format!("{:?}", once(&mut join_all(empty))));

            // Around the number up to which all futures are polled together.
            for count in [1usize, 29, 30, 31, 32, 200] {
                let gates: Vec<Gate> = (0..count).map(|_| Gate::default()).collect();
                let mut joined = join_all(gates.iter().cloned());
                let mut items = Box::pin(stream::iter(gates.clone()).buffered(count));
                let mut line = String::new();
                for at in (0..count).map(|n| (n * 7 + 3) % count).chain(0..count) {
                    gates[at].open();
                    line.push(if settled(&mut items.next()).is_ready() { 'i' } else { '.' });
                }
                line.push_str(&format!("{:?}", settled(&mut joined).map(|all| all.len())));
                out.push(line);
            }
            out
        }};
    }
    std::panic::set_hook(Box::new(|_| {}));
    let (real, ours) = (check!(futures_util), check!(rattle_futures));
    let _ = std::panic::take_hook();
    assert_eq!(real, ours);
    report("futures edges", 0, real.len(), "");
}

struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut future = std::pin::pin!(future);
    let start = std::time::Instant::now();
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return out;
        }
        std::thread::park_timeout(std::time::Duration::from_secs(20));
        assert!(start.elapsed().as_secs() < 20, "a wake was lost");
    }
}

/// What a panicking future does to its watchers.
#[test]
fn panics() {
    macro_rules! check {
        ($f:ident) => {{
            use $f::future::FutureExt;
            let mut out = Vec::new();
            for flag in [false, true] {
                let future = async move {
                    if flag {
                        panic!("inside {}", 7);
                    }
                    3
                };
                let caught = block_on(std::panic::AssertUnwindSafe(future).catch_unwind());
                out.push(caught.map_err(|e| e.downcast_ref::<String>().cloned()));
            }
            // A clone of a shared future that panicked panics too.
            let shared = async {
                if true {
                    panic!("gone")
                }
            }
            .boxed()
            .shared();
            for clone in [shared.clone(), shared] {
                let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(clone)));
                out.push(caught.map(|()| 0).map_err(|e| {
                    let text = e.downcast_ref::<&str>().map(|s| s.to_string());
                    text.or_else(|| e.downcast_ref::<String>().cloned())
                }));
            }
            out
        }};
    }
    std::panic::set_hook(Box::new(|_| {}));
    let (real, ours) = (check!(futures_util), check!(rattle_futures));
    let _ = std::panic::take_hook();
    assert_eq!(real, ours);
    report("futures panics", 0, real.len(), "");
}
