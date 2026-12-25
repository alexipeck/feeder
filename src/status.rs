use crate::ReceiverId;
use crossbeam_channel::Sender;

/// Reports nothing. The status sink of a flowline made with
/// [`FlowlineBuilder::build`](crate::FlowlineBuilder::build).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoStatus;

/// Sends every [`StatusEvent`] into a channel.
#[derive(Debug, Clone)]
pub struct ChannelStatus {
    tx: Sender<StatusEvent>,
}

impl ChannelStatus {
    /// Reports into `tx`. Events are dropped once its receiver is gone.
    pub fn new(tx: Sender<StatusEvent>) -> Self {
        Self { tx }
    }
}

/// Something that happened to a flowline or to one of its readers.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StatusEvent {
    /// A reader was made.
    ReceiverRegistered {
        /// Which reader.
        receiver_id: ReceiverId,
    },
    /// A reader left. The `recovered` items it had fetched and not handed out
    /// go to the other readers, or are dropped if the flowline was cancelled.
    ReceiverDropped {
        /// Which reader.
        receiver_id: ReceiverId,
        /// How many items it gave back.
        recovered: usize,
    },
    /// Sends are refused from now on; what was sent is still handed out.
    GracefulShutdownStarted,
    /// The flowline was cancelled.
    Cancelled,
    /// A graceful shutdown has ended: every item has been handed out.
    NoMoreWork,
    /// A reader asked for `requested` items and got fewer. Reported once,
    /// until a [`StatusEvent::Recovered`].
    Lagging {
        /// Which reader.
        receiver_id: ReceiverId,
        /// How many items it asked for.
        requested: usize,
        /// How many it got.
        received: usize,
    },
    /// A reader that was lagging got as many items as it asked for.
    Recovered {
        /// Which reader.
        receiver_id: ReceiverId,
    },
}

/// Where a flowline reports what happens to it.
///
/// The methods are called on whichever thread caused the event, with none of
/// the flowline's locks held. They should not panic: the flowline stays sound, but
/// the panic reaches whoever made the call, and an item that the call was to
/// return is lost.
pub trait StatusSink: Clone + Send + Sync + 'static {
    /// See [`StatusEvent::ReceiverRegistered`].
    fn receiver_registered(&self, _receiver_id: ReceiverId) {}
    /// See [`StatusEvent::ReceiverDropped`].
    fn receiver_dropped(&self, _receiver_id: ReceiverId, _recovered: usize) {}
    /// See [`StatusEvent::GracefulShutdownStarted`].
    fn graceful_shutdown_started(&self) {}
    /// See [`StatusEvent::Cancelled`].
    fn cancelled(&self) {}
    /// See [`StatusEvent::NoMoreWork`].
    fn no_more_work(&self) {}
    /// See [`StatusEvent::Lagging`].
    fn lagging(&self, _receiver_id: ReceiverId, _requested: usize, _received: usize) {}
    /// See [`StatusEvent::Recovered`].
    fn recovered(&self, _receiver_id: ReceiverId) {}
}

impl StatusSink for NoStatus {}

impl StatusSink for ChannelStatus {
    fn receiver_registered(&self, receiver_id: ReceiverId) {
        let _ = self
            .tx
            .send(StatusEvent::ReceiverRegistered { receiver_id });
    }
    fn receiver_dropped(&self, receiver_id: ReceiverId, recovered: usize) {
        let _ = self.tx.send(StatusEvent::ReceiverDropped {
            receiver_id,
            recovered,
        });
    }
    fn graceful_shutdown_started(&self) {
        let _ = self.tx.send(StatusEvent::GracefulShutdownStarted);
    }
    fn cancelled(&self) {
        let _ = self.tx.send(StatusEvent::Cancelled);
    }
    fn no_more_work(&self) {
        let _ = self.tx.send(StatusEvent::NoMoreWork);
    }
    fn lagging(&self, receiver_id: ReceiverId, requested: usize, received: usize) {
        let _ = self.tx.send(StatusEvent::Lagging {
            receiver_id,
            requested,
            received,
        });
    }
    fn recovered(&self, receiver_id: ReceiverId) {
        let _ = self.tx.send(StatusEvent::Recovered { receiver_id });
    }
}
