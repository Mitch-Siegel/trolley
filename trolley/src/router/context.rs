use std::{error, fmt};

use crate::{
    Router, events,
    events::{SendEventError, TrySendEventError},
    router::{InternalEventHandler, NotificationHandler, Spawnable},
    runtime::{Prio, QueuedAction, SharedActionQueue, asymmetric_queue::TryReserveError},
};

/// Context associated with a given instance of a router
///
/// Contains communication channels to the `trolley` runtime, providing the public
/// interface for interacting with a running router from within `Spawnable`,
/// `NotificationHandler` and `InternalEventHandler` implementations
pub struct RouterCtx<State>
where
    State: Spawnable,
{
    event_tx: events::Sender<State::Event>,
    q: SharedActionQueue<State>,
}

impl<State> RouterCtx<State>
where
    State: Spawnable,
{
    #[must_use]
    pub(crate) const fn new(
        event_tx: events::Sender<State::Event>,
        q: SharedActionQueue<State>,
    ) -> Self {
        Self { event_tx, q }
    }

    /// Sends an event to the outside world indicating that something happened within the router
    /// Waits for a spot in the event channel if one is not available
    ///
    /// # Errors
    /// `SendEventError::Closed` - The event receiver was dropped by user code
    #[tracing::instrument(level = "trace", skip(self, event))]
    pub async fn send_event(
        &self,
        event: State::Event,
    ) -> Result<(), SendEventError<State::Event>> {
        self.event_tx.send(event).await
    }

    /// Tries to send an event to the outside world indicating something happened within the router
    /// Doesn't wait for a spot in the event channel, returning [`TrySendEventError::Full`] if one is not available
    /// # Errors
    /// `TrySendEventError::Closed` - The event receiver was dropped by user code
    /// `TrySendEventError::Full` - No capacity was available
    #[tracing::instrument(level = "trace", skip(self, event))]
    pub fn try_send_event(
        &self,
        event: State::Event,
    ) -> Result<(), TrySendEventError<State::Event>> {
        self.event_tx.try_send(event)
    }
}

/// Error returned when trying to send a notification from [`RouterCtx::notify()`]
pub enum InternalNotifyError<T> {
    /// The router was shut down
    RouterShutdown(T),
    /// The notification queue is full
    Full(T),
}

impl<T> fmt::Debug for InternalNotifyError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "RouterShutdown(...)"),
            Self::Full(_) => write!(f, "Full(...)"),
        }
    }
}

impl<T> fmt::Display for InternalNotifyError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "router was shut down"),
            Self::Full(_) => write!(f, "no capacity to send notification"),
        }
    }
}

impl<T> error::Error for InternalNotifyError<T> {}

impl<State> RouterCtx<State>
where
    State: NotificationHandler,
{
    /// Send a notification from within the router, to be handled by the router
    /// This function is not async to prevent any possibility of deadlocking on internal sends.
    ///
    /// # Errors
    /// `InternalNotifyError::RouterShutdown` - The router was shut down
    /// `InternalNotifyError::Full` - No capacity was available
    pub fn notify(&self, notif: State::Notif) -> Result<(), InternalNotifyError<State::Notif>> {
        // allow to go overcap
        match self.q.try_reserve_with_overcap(Prio::Preempt) {
            Ok(push_guard) => {
                push_guard.push(QueuedAction::new_notif(notif, None, None, None));
                Ok(())
            }
            Err(TryReserveError::Closed) => Err(InternalNotifyError::RouterShutdown(notif)),
            Err(TryReserveError::Full) => Err(InternalNotifyError::Full(notif)),
        }
    }
}

/// Error returned when trying to send an internal event from [`RouterCtx::send_internal_event()`]
pub enum SendInternalEventError<T> {
    /// The router was shut down
    RouterShutdown(T),
    /// The internal event queue is full
    Full(T),
}

impl<T> fmt::Debug for SendInternalEventError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "RouterShutdown(...)"),
            Self::Full(_) => write!(f, "Full(...)"),
        }
    }
}

impl<T> fmt::Display for SendInternalEventError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "router was shut down"),
            Self::Full(_) => write!(f, "no capacity to send internal event"),
        }
    }
}

impl<T> error::Error for SendInternalEventError<T> {}

impl<State> RouterCtx<State>
where
    State: InternalEventHandler,
{
    /// Send an internal event from within the router, to be handled by the router
    /// This function is not async to prevent any possibility of deadlocking on internal sends.
    ///
    /// # Errors
    /// `SendInternalEventError::RouterShutdown` - The router was shut down
    /// `SendInternalEventError::Full` - No capacity was available
    pub fn send_internal_event(
        &self,
        internal_event: State::InternalEvent,
    ) -> Result<(), SendInternalEventError<State::InternalEvent>> {
        // allow to go overcap
        match self.q.try_reserve_with_overcap(Prio::Preempt) {
            Ok(push_guard) => {
                push_guard.push(QueuedAction::new_internal_event(
                    internal_event,
                    None,
                    None,
                    None,
                ));
                Ok(())
            }
            Err(TryReserveError::Closed) => {
                Err(SendInternalEventError::RouterShutdown(internal_event))
            }
            Err(TryReserveError::Full) => Err(SendInternalEventError::Full(internal_event)),
        }
    }
}

impl<State> Clone for RouterCtx<State>
where
    State: Router,
{
    fn clone(&self) -> Self {
        Self {
            event_tx: self.event_tx.clone(),
            q: self.q.clone(),
        }
    }
}
