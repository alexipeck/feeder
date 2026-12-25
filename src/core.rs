//! The queue itself.
//!
//! ```text
//! sender ─► lane ─┐               ┌─► buffer ─► reader
//! sender ─► lane ─┼─ (in batches) ┼─► buffer ─► reader
//! sender ─► lane ─┘               └─► buffer ─► reader
//!                       ▲                │
//!                       └── returned ◄───┘ (a reader left)
//! ```
//!
//! Lock order: a reader's buffer, then the front of a lane (`returned` is one
//! too), then its back. Never two buffers, and never two lanes. `readers` and
//! the parking lock are taken with nothing else held.

use crate::park::Parking;
use crate::sync::{
    AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Mutex, MutexGuard, Ordering, SPINS, YIELDS,
};
use crate::{ReceiverId, StatusSink};
use crossbeam_utils::CachePadded;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

pub(crate) const RUNNING: u8 = 0;
pub(crate) const SHUTTING_DOWN: u8 = 1;
pub(crate) const CANCELLED: u8 = 2;
pub(crate) const NO_MORE_WORK: u8 = 3;

/// Storage for more items than this is given back once a burst has been read:
/// a quarter of a megabyte for each queue.
const fn keep_capacity<T>() -> usize {
    let size = if size_of::<T>() == 0 {
        1
    } else {
        size_of::<T>()
    };
    let items = (256 << 10) / size;
    if items < 8 { 8 } else { items }
}

/// A queue in two halves, so that readers rarely get in a sender's way.
///
/// Senders write to `back`. Readers take from `front`, and the one that finds
/// it empty swaps the two. So a sender meets one reader once for every batch,
/// and not every reader for every item.
struct Lane<T> {
    back: CachePadded<Half<Back<T>>>,
    front: CachePadded<Half<VecDeque<T>>>,
    /// Senders that write here.
    senders: AtomicUsize,
}

struct Half<Q> {
    /// How many items are in `queue`, written under its lock. Without the
    /// lock, a hint.
    len: AtomicUsize,
    queue: Mutex<Q>,
}

struct Back<T> {
    items: VecDeque<T>,
    /// Every item ever sent here.
    sent: u64,
    sealed: bool,
}

impl<T> Lane<T> {
    fn new() -> Self {
        Self {
            back: CachePadded::new(Half {
                len: AtomicUsize::new(0),
                queue: Mutex::new(Back {
                    items: VecDeque::new(),
                    sent: 0,
                    sealed: false,
                }),
            }),
            front: CachePadded::new(Half {
                len: AtomicUsize::new(0),
                queue: Mutex::new(VecDeque::new()),
            }),
            senders: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn seems_empty(&self) -> bool {
        // In this order: a reader that swaps the two writes the front's length
        // first, so items on their way from one to the other are seen in one.
        self.back.len.load(Ordering::Acquire) == 0 && self.front.len.load(Ordering::Acquire) == 0
    }

    /// Adds what `add` puts in, unless the lane is sealed. Returns whether a
    /// sleeping reader should be woken, or `None` if it is sealed.
    #[inline]
    fn push(&self, parking: &Parking, add: impl FnOnce(&mut VecDeque<T>)) -> Option<bool> {
        let mut back = self.back.queue.lock();
        if back.sealed {
            return None;
        }
        let before = back.items.len();
        add(&mut back.items);
        let now = back.items.len();
        back.sent += (now - before) as u64;
        self.back.len.store(now, Ordering::Release);
        Some(parking.has_idle())
    }
}

/// A reader's own items: fetched, not yet handed out.
pub(crate) struct Reader<T> {
    pub(crate) id: ReceiverId,
    low: usize,
    high: usize,
    /// `buffer.items.len()`, written under the lock. Without it, a hint.
    len: AtomicUsize,
    /// Every item this reader handed out. Written under the buffer's lock.
    taken: AtomicU64,
    left: AtomicBool,
    buffer: Mutex<Buffer<T>>,
}

struct Buffer<T> {
    items: VecDeque<T>,
    /// The lane to look at first.
    next_lane: usize,
}

struct Readers<T> {
    present: Vec<Arc<CachePadded<Reader<T>>>>,
    /// Items handed out by readers that have left.
    taken_by_departed: u64,
    /// Every item sent, known once no more can be.
    sent_in_total: Option<u64>,
}

pub(crate) struct Core<T, S> {
    lifecycle: CachePadded<AtomicU8>,
    lanes: Box<[Lane<T>]>,
    /// Lanes from here on never had a sender.
    lanes_used: AtomicUsize,
    returned: Lane<T>,
    readers: Mutex<Readers<T>>,
    reader_count: AtomicUsize,
    parking: Parking,
    pub(crate) next_id: AtomicUsize,
    pub(crate) status: S,
}

pub(crate) type ReaderRef<T> = Arc<CachePadded<Reader<T>>>;

/// How hard to look for items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::enum_variant_names)] // "Look" is a step of its own.
enum Look {
    /// Pass by whatever somebody else is at. For a caller that looks again.
    Glance,
    /// Wait for the lock of a lane that seems to have items, unless the
    /// buffer still has some.
    Look,
    /// Wait for every lock, also where nothing seems to be: the last look
    /// before a sleep.
    Search,
}

/// Why nothing was taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Nothing {
    /// Nothing now; in the state given (`RUNNING` or `SHUTTING_DOWN`).
    Yet(u8),
    Cancelled,
    NoMoreWork,
}

impl<T: Send + 'static, S: StatusSink> Core<T, S> {
    pub(crate) fn new(lanes: usize, status: S) -> Self {
        Self {
            lifecycle: CachePadded::new(AtomicU8::new(RUNNING)),
            lanes: (0..lanes.max(1)).map(|_| Lane::new()).collect(),
            lanes_used: AtomicUsize::new(0),
            returned: Lane::new(),
            readers: Mutex::new(Readers {
                present: Vec::new(),
                taken_by_departed: 0,
                sent_in_total: None,
            }),
            reader_count: AtomicUsize::new(0),
            parking: Parking::new(),
            next_id: AtomicUsize::new(1),
            status,
        }
    }

    #[inline]
    pub(crate) fn state(&self) -> u8 {
        self.lifecycle.load(Ordering::Acquire)
    }

    // ---- Sending ----

    /// The lane with the fewest senders, for a new one.
    pub(crate) fn join_lane(&self) -> usize {
        let lane = (0..self.lanes.len())
            .min_by_key(|&lane| self.lanes[lane].senders.load(Ordering::Relaxed))
            .unwrap_or(0);
        self.lanes[lane].senders.fetch_add(1, Ordering::Relaxed);
        self.lanes_used.fetch_max(lane + 1, Ordering::Release);
        lane
    }

    pub(crate) fn leave_lane(&self, lane: usize) {
        self.lanes[lane].senders.fetch_sub(1, Ordering::Relaxed);
    }

    /// Gives the item back if the flowline takes no more.
    #[inline]
    pub(crate) fn send(&self, lane: usize, item: T) -> Result<(), T> {
        let mut item = Some(item);
        let pushed = self.lanes[lane].push(&self.parking, |items| items.extend(item.take()));
        match (pushed, item) {
            (Some(wake), _) => {
                if wake {
                    self.parking.wake_one();
                }
                Ok(())
            }
            (None, Some(item)) => Err(item),
            (None, None) => unreachable!("a sealed lane takes nothing"),
        }
    }

    pub(crate) fn send_batch(&self, lane: usize, mut items: Vec<T>) -> Result<(), Vec<T>> {
        let count = items.len();
        match self.lanes[lane].push(&self.parking, |queue| queue.extend(items.drain(..))) {
            Some(wake) => {
                if wake {
                    self.wake_for(count);
                }
                Ok(())
            }
            None => Err(items),
        }
    }

    fn wake_for(&self, items: usize) {
        for _ in 0..items {
            if !self.parking.has_idle() {
                break;
            }
            self.parking.wake_one();
        }
    }

    // ---- Reading ----

    /// `None` if the flowline has ended.
    pub(crate) fn add_reader(
        &self,
        id: ReceiverId,
        low: usize,
        high: usize,
    ) -> Option<ReaderRef<T>> {
        let mut readers = self.readers.lock();
        // Under the lock: the end is declared under it too, so a reader is
        // either refused here or told of the end.
        if matches!(self.state(), CANCELLED | NO_MORE_WORK) {
            return None;
        }
        let reader = Arc::new(CachePadded::new(Reader {
            id,
            low,
            high,
            len: AtomicUsize::new(0),
            taken: AtomicU64::new(0),
            left: AtomicBool::new(false),
            buffer: Mutex::new(Buffer {
                items: VecDeque::new(),
                next_lane: readers.present.len(),
            }),
        }));
        readers.present.push(Arc::clone(&reader));
        self.reader_count
            .store(readers.present.len(), Ordering::Relaxed);
        Some(reader)
    }

    /// Hands up to `max` items to `out`, without waiting for any. Returns how
    /// many.
    #[inline]
    pub(crate) fn try_take(
        &self,
        reader: &Reader<T>,
        max: usize,
        out: &mut impl FnMut(T),
    ) -> Result<usize, Nothing> {
        let buffer = reader.buffer.lock();
        self.take_from(reader, buffer, max, out, Look::Look)
            .or_else(|nothing| self.or_steal(reader, max, out, nothing, Look::Look))
    }

    /// Takes from the reader's buffer, after topping it up if it is low.
    #[inline]
    fn take_from(
        &self,
        reader: &Reader<T>,
        mut buffer: MutexGuard<'_, Buffer<T>>,
        max: usize,
        out: &mut impl FnMut(T),
        look: Look,
    ) -> Result<usize, Nothing> {
        let want = reader.low.max(max.min(reader.high));
        if buffer.items.len() < want {
            self.fetch(reader, &mut buffer, want, look);
        }
        let count = buffer.items.len().min(max);
        if count == 0 {
            drop(buffer);
            return Err(self.nothing(reader));
        }
        // Only this lock's holder writes it.
        let taken = reader.taken.load(Ordering::Relaxed) + count as u64;
        reader.taken.store(taken, Ordering::Release);
        let left = buffer.items.len() - count;
        reader.len.store(left, Ordering::Release);
        for _ in 0..count {
            // `out` is one of ours and only moves the item.
            out(buffer.items.pop_front().expect("counted above"));
        }
        if left == 0 && buffer.items.capacity() > keep_capacity::<T>() {
            buffer.items = VecDeque::new();
        }
        // Under the lock: `graceful_shutdown` changes the state and then takes
        // every buffer's lock once, so either it sees `taken` or this sees the
        // shutdown.
        let ending = left == 0 && self.state() == SHUTTING_DOWN;
        drop(buffer);
        if ending {
            self.try_complete();
        }
        Ok(count)
    }

    /// Tops the buffer up from what was returned and from the lanes, until it
    /// has `want` items or every place was visited.
    fn fetch(&self, reader: &Reader<T>, buffer: &mut Buffer<T>, want: usize, look: Look) {
        let before = buffer.items.len();
        if reader.left.load(Ordering::Relaxed) {
            return;
        }
        let thorough = look == Look::Search;
        // While it still has items, a reader does not wait for a lane that
        // somebody else is at.
        let wait = before == 0 && look != Look::Glance;
        if thorough || !self.returned.seems_empty() {
            // All of it, so that it is ahead of what is in the lanes.
            self.fetch_lane(&self.returned, 1, reader, buffer, wait);
        }
        // The last look before a sleep covers the lanes without a sender too:
        // one may be getting its first.
        let used = if thorough {
            self.lanes.len()
        } else {
            self.lanes_used.load(Ordering::Acquire)
        };
        // Its part of each lane and no more: the others would have to come to
        // this reader for the rest.
        let readers = self.reader_count.load(Ordering::Relaxed).max(1);
        let first = buffer.next_lane;
        for step in 0..used {
            let index = (first + step) % used;
            let lane = &self.lanes[index];
            if !thorough && lane.seems_empty() {
                continue;
            }
            self.fetch_lane(lane, readers, reader, buffer, wait);
            buffer.next_lane = index + 1;
            if buffer.items.len() >= want {
                break;
            }
        }
        let now = buffer.items.len();
        if now != before {
            reader.len.store(now, Ordering::Release);
        }
    }

    /// Moves one part in `parts` of a lane into the reader's buffer.
    fn fetch_lane(
        &self,
        lane: &Lane<T>,
        parts: usize,
        reader: &Reader<T>,
        buffer: &mut Buffer<T>,
        wait: bool,
    ) {
        let room = reader.high.saturating_sub(buffer.items.len());
        if room == 0 {
            return;
        }
        let mut front = if wait {
            lane.front.queue.lock()
        } else {
            match lane.front.queue.try_lock() {
                Some(front) => front,
                None => return,
            }
        };
        if front.is_empty() {
            let mut back = lane.back.queue.lock();
            std::mem::swap(&mut *front, &mut back.items);
            // See `seems_empty`.
            lane.front.len.store(front.len(), Ordering::Release);
            lane.back.len.store(0, Ordering::Release);
        }
        let waiting = front.len();
        if waiting == 0 {
            return;
        }
        let share = waiting.div_ceil(parts).min(room);
        if share == waiting && buffer.items.is_empty() && front.capacity() <= keep_capacity::<T>() {
            std::mem::swap(&mut *front, &mut buffer.items);
        } else {
            buffer.items.extend(front.drain(..share));
        }
        let left = waiting - share;
        lane.front.len.store(left, Ordering::Release);
        let spent = (left == 0 && front.capacity() > keep_capacity::<T>())
            .then(|| std::mem::take(&mut *front));
        drop(front);
        drop(spent);
    }

    #[cold]
    fn nothing(&self, reader: &Reader<T>) -> Nothing {
        match self.state() {
            CANCELLED => Nothing::Cancelled,
            NO_MORE_WORK => Nothing::NoMoreWork,
            _ if reader.left.load(Ordering::Acquire) => Nothing::NoMoreWork,
            state => Nothing::Yet(state),
        }
    }

    /// Nothing is on its way to this reader: take what waits behind another.
    #[cold]
    fn or_steal(
        &self,
        reader: &Reader<T>,
        max: usize,
        out: &mut impl FnMut(T),
        nothing: Nothing,
        look: Look,
    ) -> Result<usize, Nothing> {
        if !matches!(nothing, Nothing::Yet(_)) || self.reader_count.load(Ordering::Relaxed) < 2 {
            return Err(nothing);
        }
        let others: Vec<_> = {
            let readers = self.readers.lock();
            readers
                .present
                .iter()
                .filter(|other| other.id != reader.id)
                .filter(|other| look == Look::Search || other.len.load(Ordering::Acquire) != 0)
                .cloned()
                .collect()
        };
        for other in others {
            let loot: VecDeque<T> = {
                let mut buffer = other.buffer.lock();
                let count = buffer.items.len().div_ceil(2).min(reader.high);
                if count == 0 {
                    continue;
                }
                let loot = buffer.items.drain(..count).collect();
                other.len.store(buffer.items.len(), Ordering::Release);
                loot
            };
            // Between the two buffers the loot is in neither. No end can be
            // declared meanwhile, because nobody has counted it as taken.
            let mut buffer = reader.buffer.lock();
            if reader.left.load(Ordering::Relaxed) {
                drop(buffer);
                self.give_back(loot);
                return Err(Nothing::NoMoreWork);
            }
            buffer.items.extend(loot);
            reader.len.store(buffer.items.len(), Ordering::Release);
            // Whoever fell asleep while the loot was in neither buffer has not
            // seen it: one wake for each item, less the one taken here.
            let wakes = if self.parking.has_idle() {
                buffer.items.len() - 1
            } else {
                0
            };
            let taken = self.take_from(reader, buffer, max, out, Look::Glance);
            self.wake_for(wakes);
            // Another thread that shares this reader may have been quicker.
            if taken.is_ok() {
                return taken;
            }
        }
        Err(self.nothing(reader))
    }

    /// Whether an item seems to wait somewhere in the open.
    fn looks_ready(&self, reader: &Reader<T>) -> bool {
        let used = self.lanes_used.load(Ordering::Acquire);
        !self.returned.seems_empty()
            || reader.len.load(Ordering::Acquire) != 0
            || self.lanes[..used].iter().any(|lane| !lane.seems_empty())
    }

    /// Hands out up to `max` items, waiting for the first until `deadline`.
    #[inline]
    pub(crate) fn take(
        &self,
        reader: &Reader<T>,
        max: usize,
        deadline: Option<Instant>,
        out: &mut impl FnMut(T),
    ) -> Result<usize, Nothing> {
        let buffer = reader.buffer.lock();
        match self.take_from(reader, buffer, max, out, Look::Glance) {
            Err(Nothing::Yet(_)) => self.take_slowly(reader, max, deadline, out),
            done => done,
        }
    }

    #[cold]
    fn take_slowly(
        &self,
        reader: &Reader<T>,
        max: usize,
        deadline: Option<Instant>,
        out: &mut impl FnMut(T),
    ) -> Result<usize, Nothing> {
        let mut woken = false;
        let taken = self.wait_and_take(reader, max, deadline, &mut woken, out);
        if woken && taken.is_err() {
            self.parking.wake_one();
        }
        taken
    }

    /// Sets `woken` to whether its last sleep ended with a wake.
    fn wait_and_take(
        &self,
        reader: &Reader<T>,
        max: usize,
        deadline: Option<Instant>,
        woken: &mut bool,
        out: &mut impl FnMut(T),
    ) -> Result<usize, Nothing> {
        loop {
            for round in 0..SPINS + YIELDS {
                if self.looks_ready(reader) || self.state() != RUNNING {
                    let buffer = reader.buffer.lock();
                    match self.take_from(reader, buffer, max, out, Look::Glance) {
                        Err(Nothing::Yet(_)) => {}
                        done => return done,
                    }
                }
                if round < SPINS {
                    for _ in 0..1 << round {
                        std::hint::spin_loop();
                    }
                } else {
                    std::thread::yield_now();
                }
            }
            self.parking.register();
            let buffer = reader.buffer.lock();
            let taken = self
                .take_from(reader, buffer, max, out, Look::Search)
                .or_else(|nothing| self.or_steal(reader, max, out, nothing, Look::Search));
            if !matches!(taken, Err(Nothing::Yet(_))) {
                self.parking.leave();
                return taken;
            }
            let ended = || {
                matches!(self.state(), CANCELLED | NO_MORE_WORK)
                    || reader.left.load(Ordering::Acquire)
            };
            *woken = self.parking.sleep(ended, deadline);
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return self.try_take(reader, max, out);
            }
        }
    }

    // ---- Endings ----

    fn give_back(&self, items: VecDeque<T>) {
        let count = items.len();
        if count == 0 {
            return;
        }
        // Refused after a `cancel`: nobody will ask for them.
        let mut items = Some(items);
        let wake = self.returned.push(&self.parking, |queue| {
            queue.extend(items.take().into_iter().flatten())
        });
        if wake == Some(true) {
            self.wake_for(count);
        }
    }

    /// The reader leaves; what it had fetched goes back. Returns how much
    /// that was, or `None` if it had left already.
    pub(crate) fn remove_reader(&self, reader: &Reader<T>) -> Option<usize> {
        let items = {
            let mut buffer = reader.buffer.lock();
            if reader.left.swap(true, Ordering::AcqRel) {
                return None;
            }
            reader.len.store(0, Ordering::Release);
            std::mem::take(&mut buffer.items)
        };
        let returned = items.len();
        {
            let mut readers = self.readers.lock();
            readers.present.retain(|other| other.id != reader.id);
            readers.taken_by_departed += reader.taken.load(Ordering::Acquire);
            self.reader_count
                .store(readers.present.len(), Ordering::Relaxed);
        }
        self.give_back(items);
        // Other threads may be waiting on this very reader.
        self.parking.wake_all();
        Some(returned)
    }

    fn move_state(&self, from: u8, to: u8) -> bool {
        self.lifecycle
            .compare_exchange(from, to, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn graceful_shutdown(&self) {
        if !self.move_state(RUNNING, SHUTTING_DOWN) {
            return;
        }
        let mut sent = 0;
        for lane in &self.lanes {
            let mut back = lane.back.queue.lock();
            back.sealed = true;
            sent += back.sent;
        }
        // The report comes before that of the end, which can come as soon as
        // the number is known. The rest is done even if the report panics:
        // the readers would wait for ever.
        struct Rest<'a, T: Send + 'static, S: StatusSink>(&'a Core<T, S>, u64);
        impl<T: Send + 'static, S: StatusSink> Drop for Rest<'_, T, S> {
            fn drop(&mut self) {
                self.0.all_sent(self.1);
            }
        }
        let _rest = Rest(self, sent);
        self.status.graceful_shutdown_started();
    }

    /// No more than these `sent` items can come.
    fn all_sent(&self, sent: u64) {
        let present = {
            let mut readers = self.readers.lock();
            readers.sent_in_total = Some(sent);
            readers.present.clone()
        };
        // See `take_from`: from here on, whoever empties a buffer looks
        // whether that was the end.
        for reader in present {
            drop(reader.buffer.lock());
        }
        self.try_complete();
    }

    /// Declares the end if every item sent has been handed out.
    ///
    /// Both sides are counts that only grow, and one of them is final. A sum
    /// of the readers' counts, read one after another, may be too small but
    /// never too large, so when it says "all" that is true wherever the items
    /// were in between.
    #[cold]
    fn try_complete(&self) {
        {
            let readers = self.readers.lock();
            let taken = readers.taken_by_departed
                + readers
                    .present
                    .iter()
                    .map(|reader| reader.taken.load(Ordering::Acquire))
                    .sum::<u64>();
            if readers.sent_in_total != Some(taken) || !self.move_state(SHUTTING_DOWN, NO_MORE_WORK)
            {
                return;
            }
        }
        self.parking.wake_all();
        self.status.no_more_work();
    }

    pub(crate) fn cancel(&self) {
        {
            let _readers = self.readers.lock();
            if !self.move_state(RUNNING, CANCELLED) && !self.move_state(SHUTTING_DOWN, CANCELLED) {
                return;
            }
        }
        // Dropping an item runs the user's code, which may panic: it comes
        // last, when the flowline is done with everything else.
        let mut dropped = Vec::with_capacity(2 * self.lanes.len() + 2);
        for lane in self.lanes.iter().chain([&self.returned]) {
            let mut front = lane.front.queue.lock();
            let mut back = lane.back.queue.lock();
            back.sealed = true;
            dropped.push(std::mem::take(&mut *front));
            dropped.push(std::mem::take(&mut back.items));
            lane.front.len.store(0, Ordering::Release);
            lane.back.len.store(0, Ordering::Release);
        }
        self.parking.wake_all();
        self.status.cancelled();
        drop(dropped);
    }

    /// How many items wait, the ones readers have fetched included.
    pub(crate) fn len(&self) -> usize {
        let in_lanes: usize = self
            .lanes
            .iter()
            .chain([&self.returned])
            .map(|lane| {
                lane.back.len.load(Ordering::Acquire) + lane.front.len.load(Ordering::Acquire)
            })
            .sum();
        let readers = self.readers.lock();
        let fetched: usize = readers
            .present
            .iter()
            .map(|reader| reader.len.load(Ordering::Acquire))
            .sum();
        in_lanes + fetched
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn parked(&self) -> (usize, usize, usize) {
        self.parking.counts()
    }
}
