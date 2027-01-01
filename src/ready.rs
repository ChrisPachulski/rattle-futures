//! Polls only those of many futures that were woken. rattle_rt uses this too.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};

/// Up to so many futures are polled all together, which costs less than knowing which were woken.
/// futures-util's `join_all` draws the line there too.
pub const FEW: usize = 30;

/// The keys of futures that were woken, in that order, and who polls them.
pub struct Ready {
    woken: Arc<Mutex<Woken>>,
    /// Taken from `woken`, to be polled now.
    batch: VecDeque<u64>,
}

struct Woken {
    keys: VecDeque<u64>,
    waker: Option<Waker>,
}

struct Entry {
    key: u64,
    is_queued: AtomicBool,
    woken: Arc<Mutex<Woken>>,
}

/// One future's waker.
pub struct EntryWaker {
    entry: Arc<Entry>,
    waker: Waker,
}

impl Ready {
    pub fn new() -> Ready {
        let woken = Woken { keys: VecDeque::new(), waker: None };
        Ready { woken: Arc::new(Mutex::new(woken)), batch: VecDeque::new() }
    }

    /// Adds a future. It has to be polled first, or woken by hand.
    pub fn add(&self, key: u64) -> EntryWaker {
        let entry = Arc::new(Entry { key, is_queued: AtomicBool::new(false), woken: self.woken.clone() });
        EntryWaker { waker: Waker::from(entry.clone()), entry }
    }

    /// Takes the futures that were woken. Each that is woken from now on wakes the task, so a future that
    /// always wakes itself still lets the task's thread do something else.
    pub fn start(&mut self, cx: &mut Context<'_>) {
        let mut woken = self.woken.lock().unwrap();
        let is_known = match &woken.waker {
            Some(waker) => waker.will_wake(cx.waker()),
            None => false,
        };
        if !is_known {
            woken.waker = Some(cx.waker().clone());
        }
        if self.batch.is_empty() {
            std::mem::swap(&mut self.batch, &mut woken.keys);
        } else {
            self.batch.append(&mut woken.keys);
        }
    }

    /// The next of the futures that `start` took.
    pub fn next(&mut self) -> Option<u64> {
        self.batch.pop_front()
    }
}

impl Default for Ready {
    fn default() -> Ready {
        Ready::new()
    }
}

impl EntryWaker {
    /// The waker for a poll of this future, which may be woken again from then on.
    pub fn begin(&self) -> &Waker {
        self.entry.is_queued.store(false, Ordering::SeqCst);
        &self.waker
    }
}

impl Wake for Entry {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.is_queued.swap(true, Ordering::SeqCst) {
            return;
        }
        let waker = {
            let mut woken = self.woken.lock().unwrap();
            woken.keys.push_back(self.key);
            woken.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}
