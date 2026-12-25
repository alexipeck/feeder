//! The locks and atomics of the queue: the real ones, or with `--cfg loom`
//! those of loom, which tries every order threads can take (see `model.rs`).

pub(crate) use imp::*;

#[cfg(not(loom))]
mod imp {
    pub(crate) use parking_lot::{Condvar, Mutex, MutexGuard};
    pub(crate) use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};

    /// Before it sleeps, a reader looks this often, with a pause that doubles
    /// every time. Looking takes the cache line from the sender, so looking all
    /// the time costs more than it gains.
    pub(crate) const SPINS: u32 = 7;
    /// Then it looks this often with the processor offered to others in between.
    pub(crate) const YIELDS: u32 = 4;
}

/// Loom's locks behind the interface of `parking_lot`'s.
#[cfg(loom)]
mod imp {
    pub(crate) use loom::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
    use std::ops::{Deref, DerefMut};
    use std::time::Instant;

    // A reader goes to sleep at once: there would be no end of orders.
    pub(crate) const SPINS: u32 = 0;
    pub(crate) const YIELDS: u32 = 0;

    pub(crate) struct Mutex<T>(loom::sync::Mutex<T>);
    pub(crate) struct MutexGuard<'a, T>(Option<loom::sync::MutexGuard<'a, T>>);
    pub(crate) struct Condvar(loom::sync::Condvar);

    impl<T> Mutex<T> {
        pub(crate) fn new(value: T) -> Self {
            Self(loom::sync::Mutex::new(value))
        }
        pub(crate) fn lock(&self) -> MutexGuard<'_, T> {
            MutexGuard(Some(self.0.lock().unwrap()))
        }
        pub(crate) fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
            self.0.try_lock().ok().map(|guard| MutexGuard(Some(guard)))
        }
    }

    impl<T> Deref for MutexGuard<'_, T> {
        type Target = T;
        fn deref(&self) -> &T {
            self.0.as_ref().unwrap()
        }
    }

    impl<T> DerefMut for MutexGuard<'_, T> {
        fn deref_mut(&mut self) -> &mut T {
            self.0.as_mut().unwrap()
        }
    }

    impl Condvar {
        pub(crate) fn new() -> Self {
            Self(loom::sync::Condvar::new())
        }
        pub(crate) fn notify_one(&self) {
            self.0.notify_one();
        }
        pub(crate) fn notify_all(&self) {
            self.0.notify_all();
        }
        pub(crate) fn wait<T>(&self, guard: &mut MutexGuard<'_, T>) {
            guard.0 = Some(self.0.wait(guard.0.take().unwrap()).unwrap());
        }
        pub(crate) fn wait_until<T>(&self, _: &mut MutexGuard<'_, T>, _: Instant) {
            unreachable!("loom has no clock");
        }
    }
}
