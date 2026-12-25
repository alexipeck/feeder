#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

use crossbeam_channel::Receiver;
use std::fmt;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use thiserror::Error;

mod core;
mod park;
#[allow(missing_docs)] // The fields of the events say what they are.
mod status;
mod sync;

use crate::core::{CANCELLED, Core, NO_MORE_WORK, Nothing, ReaderRef, SHUTTING_DOWN};
pub use status::{ChannelStatus, NoStatus, StatusEvent, StatusSink};

/// Names a [`Flowline`] handle. Each clone has its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FlowlineId(pub usize);

/// Names a reader. Later readers of a flowline have higher numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReceiverId(pub usize);

/// Why a flowline gave out no sender or reader.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccessError {
    /// The flowline was cancelled.
    #[error("cancelled")]
    Cancelled,
    /// The flowline was shut down and every item has been handed out.
    #[error("no more work")]
    NoMoreWork,
    /// The low water mark was not below the high one.
    #[error("low water mark must be less than high water mark")]
    InvalidWaterMarks,
}

/// Why an item was not sent. It holds the item: `T` for
/// [`FlowlineTx::send`], `Vec<T>` for [`FlowlineTx::send_batch`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SendError<T> {
    /// A graceful shutdown has begun.
    IngressSealed(T),
    /// The flowline was cancelled.
    Cancelled(T),
    /// A graceful shutdown has ended.
    NoMoreWork(T),
}

impl<T> SendError<T> {
    /// What was not sent.
    pub fn into_inner(self) -> T {
        match self {
            Self::IngressSealed(item) | Self::Cancelled(item) | Self::NoMoreWork(item) => item,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::IngressSealed(_) => "IngressSealed",
            Self::Cancelled(_) => "Cancelled",
            Self::NoMoreWork(_) => "NoMoreWork",
        }
    }
}

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(..)", self.name())
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::IngressSealed(_) => "the flowline is shutting down",
            Self::Cancelled(_) => "the flowline was cancelled",
            Self::NoMoreWork(_) => "the flowline has shut down",
        })
    }
}

impl<T> std::error::Error for SendError<T> {}

/// Why a reader got nothing, and never will.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum GetError {
    /// The flowline was cancelled.
    #[error("cancelled")]
    Cancelled,
    /// The flowline was shut down and every item has been handed out, or this
    /// reader left ([`FlowlineRx::cancel`]).
    #[error("no more work")]
    NoMoreWork,
}

/// Why a reader that waited for a limited time got nothing.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum GetTimeoutError {
    /// Nothing came in time.
    #[error("timed out")]
    Timeout,
    /// See [`GetError::Cancelled`].
    #[error("cancelled")]
    Cancelled,
    /// See [`GetError::NoMoreWork`].
    #[error("no more work")]
    NoMoreWork,
}

/// What [`FlowlineRx::try_get`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TryGet<T> {
    /// At least one item.
    Items(Vec<T>),
    /// Nothing at the moment.
    Empty,
    /// Nothing at the moment, and nothing more is being sent. Another reader
    /// may still leave and give items back.
    InShutdown,
    /// See [`GetError::NoMoreWork`].
    NoMoreWork,
    /// See [`GetError::Cancelled`].
    Cancelled,
}

/// What [`FlowlineRx::try_get_one`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TryGetOne<T> {
    /// An item.
    Item(T),
    /// See [`TryGet::Empty`].
    Empty,
    /// See [`TryGet::InShutdown`].
    InShutdown,
    /// See [`TryGet::NoMoreWork`].
    NoMoreWork,
    /// See [`TryGet::Cancelled`].
    Cancelled,
}

/// Settings for a new [`Flowline`]. Made by [`Flowline::builder`].
pub struct FlowlineBuilder<T> {
    lanes: NonZeroUsize,
    _items: PhantomData<fn(T)>,
}

impl<T: Send + 'static> FlowlineBuilder<T> {
    /// How many queues the senders are spread over. The default is one for
    /// each thread the machine runs at once.
    ///
    /// Senders on different lanes do not get in each other's way, but the
    /// order between their items is lost. With one lane, items are fetched in
    /// the order they were sent in, whoever sent them.
    pub fn lanes(mut self, lanes: NonZeroUsize) -> Self {
        self.lanes = lanes;
        self
    }

    /// A flowline that reports nothing.
    pub fn build(self) -> Flowline<T, NoStatus> {
        self.build_with_sink(NoStatus)
    }

    /// A flowline that reports into the channel returned with it. The channel
    /// has no bound: read it, or drop it.
    pub fn build_with_status(self) -> (Flowline<T, ChannelStatus>, Receiver<StatusEvent>) {
        let (tx, rx) = crossbeam_channel::unbounded();
        (self.build_with_sink(ChannelStatus::new(tx)), rx)
    }

    /// A flowline that reports to `status`.
    pub fn build_with_sink<S: StatusSink>(self, status: S) -> Flowline<T, S> {
        let core = Arc::new(Core::new(self.lanes.get(), status));
        Flowline {
            id: FlowlineId(core.next_id.fetch_add(1, Ordering::Relaxed)),
            source: Arc::new(Source { core }),
        }
    }
}

impl<T: Send + 'static> Default for FlowlineBuilder<T> {
    fn default() -> Self {
        Self {
            lanes: std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN),
            _items: PhantomData,
        }
    }
}

/// Held by whoever can still cause items to be sent. Nothing more can come
/// once the last one is gone.
struct Source<T: Send + 'static, S: StatusSink> {
    core: Arc<Core<T, S>>,
}

impl<T: Send + 'static, S: StatusSink> Drop for Source<T, S> {
    fn drop(&mut self) {
        self.core.graceful_shutdown();
    }
}

/// Hands items from many senders to many readers, each item to one reader.
///
/// It makes the senders ([`Flowline::tx`]) and readers ([`Flowline::rx`]) and ends
/// the flowline. Dropping the last `Flowline` and [`FlowlineTx`] is a
/// [`Flowline::graceful_shutdown`].
pub struct Flowline<T: Send + 'static, S: StatusSink = NoStatus> {
    id: FlowlineId,
    source: Arc<Source<T, S>>,
}

impl<T: Send + 'static> Flowline<T, NoStatus> {
    /// Settings for a new flowline.
    pub fn builder() -> FlowlineBuilder<T> {
        FlowlineBuilder::default()
    }
}

impl<T: Send + 'static, S: StatusSink> Flowline<T, S> {
    /// This handle's name.
    pub fn id(&self) -> FlowlineId {
        self.id
    }

    fn check_open(&self) -> Result<(), AccessError> {
        match self.source.core.state() {
            CANCELLED => Err(AccessError::Cancelled),
            NO_MORE_WORK => Err(AccessError::NoMoreWork),
            _ => Ok(()),
        }
    }

    /// A new sender. During a graceful shutdown it is given out, and its sends
    /// are refused.
    pub fn tx(&self) -> Result<FlowlineTx<T, S>, AccessError> {
        self.check_open()?;
        Ok(FlowlineTx::new(Arc::clone(&self.source)))
    }

    /// A new reader. It fetches more items when it holds fewer than `low`, and
    /// then holds at most `high`.
    ///
    /// A high `high` means fewer trips to the shared queues. Items a busy
    /// reader holds are not stuck: a reader that finds nothing else takes them.
    pub fn rx(&self, low: NonZeroUsize, high: NonZeroUsize) -> Result<FlowlineRx<T, S>, AccessError> {
        if low >= high {
            return Err(AccessError::InvalidWaterMarks);
        }
        let core = &self.source.core;
        let id = ReceiverId(core.next_id.fetch_add(1, Ordering::Relaxed));
        let Some(reader) = core.add_reader(id, low.get(), high.get()) else {
            self.check_open()?;
            return Err(AccessError::NoMoreWork);
        };
        // Made first: if the report panics, the reader leaves again.
        let rx = FlowlineRx {
            core: Arc::clone(core),
            reader,
            lagging: AtomicBool::new(false),
        };
        core.status.receiver_registered(id);
        Ok(rx)
    }

    /// About how many items wait to be handed out, those that readers have
    /// fetched included. An item that moves meanwhile can be missed or counted
    /// twice.
    pub fn len(&self) -> usize {
        self.source.core.len()
    }

    /// Whether [`Flowline::len`] is 0.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Refuses sends from now on. What was sent before is still handed out,
    /// and then the readers are told [`GetError::NoMoreWork`]. Does not wait
    /// for that. With items left and no reader, the flowline ends once a new
    /// reader has taken them.
    pub fn graceful_shutdown(&self) {
        self.source.core.graceful_shutdown();
    }

    /// Ends the flowline now, and drops what no reader has fetched. A reader
    /// still hands out what it holds, and then [`GetError::Cancelled`].
    pub fn cancel(&self) {
        self.source.core.cancel();
    }
}

impl<T: Send + 'static, S: StatusSink> Clone for Flowline<T, S> {
    fn clone(&self) -> Self {
        let id = self.source.core.next_id.fetch_add(1, Ordering::Relaxed);
        Self {
            id: FlowlineId(id),
            source: Arc::clone(&self.source),
        }
    }
}

/// Sends items into a [`Flowline`]. Never waits for room: a flowline has no bound.
///
/// Give each thread its own clone. Clones are spread over the flowline's lanes,
/// while threads that share one sender share its lane.
pub struct FlowlineTx<T: Send + 'static, S: StatusSink = NoStatus> {
    source: Arc<Source<T, S>>,
    lane: usize,
}

impl<T: Send + 'static, S: StatusSink> FlowlineTx<T, S> {
    fn new(source: Arc<Source<T, S>>) -> Self {
        let lane = source.core.join_lane();
        Self { source, lane }
    }

    /// Sends an item, or gives it back if the flowline has ended.
    #[inline]
    pub fn send(&self, item: T) -> Result<(), SendError<T>> {
        let core = &self.source.core;
        core.send(self.lane, item)
            .map_err(|item| self.refused(item))
    }

    /// Sends all the items or none. Much cheaper than sending them one by one.
    pub fn send_batch(&self, items: Vec<T>) -> Result<(), SendError<Vec<T>>> {
        let core = &self.source.core;
        core.send_batch(self.lane, items)
            .map_err(|items| self.refused(items))
    }

    #[cold]
    fn refused<I>(&self, items: I) -> SendError<I> {
        match self.source.core.state() {
            CANCELLED => SendError::Cancelled(items),
            NO_MORE_WORK => SendError::NoMoreWork(items),
            _ => SendError::IngressSealed(items),
        }
    }
}

impl<T: Send + 'static, S: StatusSink> Clone for FlowlineTx<T, S> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.source))
    }
}

impl<T: Send + 'static, S: StatusSink> Drop for FlowlineTx<T, S> {
    fn drop(&mut self) {
        self.source.core.leave_lane(self.lane);
    }
}

/// Takes items out of a [`Flowline`]. Made by [`Flowline::rx`].
///
/// Give each thread its own. Threads may share one, but then they wait for
/// each other's look into its buffer.
///
/// When a reader is dropped, the items it had fetched and not handed out go to
/// the other readers, ahead of what was sent since.
pub struct FlowlineRx<T: Send + 'static, S: StatusSink = NoStatus> {
    core: Arc<Core<T, S>>,
    reader: ReaderRef<T>,
    lagging: AtomicBool,
}

impl<T: Send + 'static, S: StatusSink> FlowlineRx<T, S> {
    /// This reader's name.
    pub fn id(&self) -> ReceiverId {
        self.reader.id
    }

    /// Waits for an item.
    #[inline]
    pub fn get_one(&self) -> Result<T, GetError> {
        let mut item = None;
        let taken = self
            .core
            .take(&self.reader, 1, None, &mut |it| item = Some(it));
        match (taken, item) {
            (Ok(count), Some(item)) => {
                self.note(1, count);
                Ok(item)
            }
            (nothing, _) => Err(ended(nothing)),
        }
    }

    /// Waits for an item for at most `timeout`.
    pub fn get_one_timeout(&self, timeout: Duration) -> Result<T, GetTimeoutError> {
        // A time too far off to be told is no limit.
        let deadline = Instant::now().checked_add(timeout);
        let mut item = None;
        let taken = self
            .core
            .take(&self.reader, 1, deadline, &mut |it| item = Some(it));
        match (taken, item) {
            (Ok(count), Some(item)) => {
                self.note(1, count);
                Ok(item)
            }
            (Err(Nothing::Cancelled), _) => Err(GetTimeoutError::Cancelled),
            (Err(Nothing::NoMoreWork), _) => Err(GetTimeoutError::NoMoreWork),
            _ => Err(GetTimeoutError::Timeout),
        }
    }

    /// Waits for an item, and returns it with more if there are more: up to
    /// `max` and to the reader's high water mark, and of what waits in the
    /// lanes no more than this reader's share.
    pub fn get(&self, max: NonZeroUsize) -> Result<Vec<T>, GetError> {
        let mut items = Vec::new();
        self.get_into(&mut items, max)?;
        Ok(items)
    }

    /// Like [`FlowlineRx::get`], but adds the items to a vector the caller can
    /// use again and again. Returns how many there were.
    pub fn get_into(&self, items: &mut Vec<T>, max: NonZeroUsize) -> Result<usize, GetError> {
        let taken = self
            .core
            .take(&self.reader, max.get(), None, &mut |it| items.push(it));
        match taken {
            Ok(count) => {
                self.note(max.get(), count);
                Ok(count)
            }
            nothing => Err(ended(nothing)),
        }
    }

    /// Like [`FlowlineRx::get`] without waiting. It can miss an item that
    /// another reader is just taking over from a third.
    pub fn try_get(&self, max: NonZeroUsize) -> TryGet<T> {
        let mut items = Vec::new();
        let taken = self
            .core
            .try_take(&self.reader, max.get(), &mut |it| items.push(it));
        match taken {
            Ok(count) => {
                self.note(max.get(), count);
                TryGet::Items(items)
            }
            Err(Nothing::Yet(SHUTTING_DOWN)) => TryGet::InShutdown,
            Err(Nothing::Yet(_)) => TryGet::Empty,
            Err(Nothing::Cancelled) => TryGet::Cancelled,
            Err(Nothing::NoMoreWork) => TryGet::NoMoreWork,
        }
    }

    /// An item, if there is one now.
    #[inline]
    pub fn try_get_one(&self) -> TryGetOne<T> {
        let mut item = None;
        let taken = self
            .core
            .try_take(&self.reader, 1, &mut |it| item = Some(it));
        match (taken, item) {
            (Ok(count), Some(item)) => {
                self.note(1, count);
                TryGetOne::Item(item)
            }
            (Err(Nothing::Yet(SHUTTING_DOWN)), _) => TryGetOne::InShutdown,
            (Err(Nothing::Cancelled), _) => TryGetOne::Cancelled,
            (Err(Nothing::NoMoreWork), _) => TryGetOne::NoMoreWork,
            _ => TryGetOne::Empty,
        }
    }

    /// The items as they come, waiting for each, until the flowline has ended or
    /// this reader has left.
    pub fn iter(&self) -> impl Iterator<Item = T> + '_ {
        std::iter::from_fn(|| self.get_one().ok())
    }

    /// Makes this reader leave, as if it was dropped: what it holds goes to
    /// the other readers, and everybody who uses it is told
    /// [`GetError::NoMoreWork`]. The flowline goes on.
    pub fn cancel(&self) {
        if let Some(recovered) = self.core.remove_reader(&self.reader) {
            self.core.status.receiver_dropped(self.reader.id, recovered);
        }
    }

    /// Reports a reader that gets less than it asks for, once.
    #[inline]
    fn note(&self, requested: usize, received: usize) {
        if received < requested || self.lagging.load(Ordering::Relaxed) {
            self.note_lag(requested, received);
        }
    }

    #[cold]
    fn note_lag(&self, requested: usize, received: usize) {
        if self.core.state() != crate::core::RUNNING {
            return;
        }
        let lags = received < requested;
        if self.lagging.swap(lags, Ordering::Relaxed) == lags {
            return;
        }
        if lags {
            self.core
                .status
                .lagging(self.reader.id, requested, received);
        } else {
            self.core.status.recovered(self.reader.id);
        }
    }
}

fn ended(nothing: Result<usize, Nothing>) -> GetError {
    match nothing {
        Err(Nothing::Cancelled) => GetError::Cancelled,
        _ => GetError::NoMoreWork,
    }
}

impl<T: Send + 'static, S: StatusSink> Drop for FlowlineRx<T, S> {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl<T> fmt::Debug for FlowlineBuilder<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowlineBuilder")
            .field("lanes", &self.lanes)
            .finish()
    }
}

impl<T: Send + 'static, S: StatusSink> fmt::Debug for Flowline<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flowline")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<T: Send + 'static, S: StatusSink> fmt::Debug for FlowlineTx<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowlineTx")
            .field("lane", &self.lane)
            .finish_non_exhaustive()
    }
}

impl<T: Send + 'static, S: StatusSink> fmt::Debug for FlowlineRx<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowlineRx")
            .field("id", &self.id())
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, loom))]
mod model;
#[cfg(all(test, not(loom)))]
mod tests;
