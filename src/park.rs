//! Where readers sleep when there is nothing to hand out.
//!
//! Losing a wake would leave a reader asleep beside an item. What rules it out:
//!
//! - A reader first counts itself as idle (`register`), and only then looks,
//!   one last time and *under each lock*, at every place an item can be.
//! - Whoever puts an item somewhere reads `idle` *while it holds that place's
//!   lock*, after putting it there.
//!
//! The two critical sections on a lock are ordered. Either the reader's comes
//! second, and it finds the item, or the writer's does, and it then sees the
//! reader counted. It follows that while a reader sleeps, every item that is
//! waiting has brought a wake of its own. A reader that was woken and leaves
//! without an item, because it was cancelled or its time was up, passes the
//! wake on. So a send needs no fence and no write to anything that other
//! senders write, as long as nobody sleeps.

use crate::sync::{AtomicUsize, Condvar, Mutex, Ordering};
use crossbeam_utils::CachePadded;
use std::time::Instant;

pub(crate) struct Parking {
    /// Readers registered that no wake is on its way to: `registered - wakes`.
    idle: CachePadded<AtomicUsize>,
    state: CachePadded<Mutex<State>>,
    wake: Condvar,
}

#[derive(Default)]
struct State {
    registered: usize,
    /// Wakes given out and not yet taken. Never more than `registered`.
    wakes: usize,
}

impl Parking {
    pub(crate) fn new() -> Self {
        Self {
            idle: CachePadded::new(AtomicUsize::new(0)),
            state: CachePadded::new(Mutex::new(State::default())),
            wake: Condvar::new(),
        }
    }

    /// Whether somebody sleeps, or is about to, and has not been woken. Call
    /// it under the lock of the place an item was just put.
    #[inline]
    pub(crate) fn has_idle(&self) -> bool {
        self.idle.load(Ordering::Relaxed) != 0
    }

    #[cold]
    pub(crate) fn wake_one(&self) {
        let mut state = self.state.lock();
        if state.registered > state.wakes {
            state.wakes += 1;
            self.idle.fetch_sub(1, Ordering::Relaxed);
            drop(state);
            self.wake.notify_one();
        }
    }

    /// Makes every sleeper look at its `ended` again.
    pub(crate) fn wake_all(&self) {
        // With the lock: a sleeper between its look at `ended` and its wait
        // would miss the notification.
        let _state = self.state.lock();
        self.wake.notify_all();
    }

    /// Announces that the caller is about to sleep. It must then look for an
    /// item under every lock, and call `leave` or `sleep`.
    pub(crate) fn register(&self) {
        let mut state = self.state.lock();
        state.registered += 1;
        self.idle.fetch_add(1, Ordering::Relaxed);
    }

    /// Takes back `register`: there is something to do after all.
    pub(crate) fn leave(&self) {
        self.unregister(&mut self.state.lock());
    }

    /// Sleeps until woken, until `ended` or until `deadline`. Returns whether
    /// it was woken: then an item may be waiting that nobody else was told of,
    /// and a caller that leaves without one has to pass the wake on.
    #[must_use]
    pub(crate) fn sleep(&self, ended: impl Fn() -> bool, deadline: Option<Instant>) -> bool {
        let mut state = self.state.lock();
        loop {
            // First, so that a wake that comes with the deadline is not left
            // for a sleeper that nobody notifies.
            if state.wakes > 0 {
                state.wakes -= 1;
                state.registered -= 1;
                return true;
            }
            if ended() {
                break;
            }
            match deadline {
                None => self.wake.wait(&mut state),
                Some(deadline) => {
                    if Instant::now() >= deadline {
                        break;
                    }
                    self.wake.wait_until(&mut state, deadline);
                }
            }
        }
        self.unregister(&mut state);
        false
    }

    fn unregister(&self, state: &mut State) {
        state.registered -= 1;
        if state.wakes > state.registered {
            state.wakes -= 1;
        } else {
            self.idle.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let state = self.state.lock();
        (
            state.registered,
            state.wakes,
            self.idle.load(Ordering::Relaxed),
        )
    }
}
