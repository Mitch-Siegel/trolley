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
    // FUTURE: unify rustdoc verbiage around capacity/spots/etc..., names of error types ::Closed vs ::RouterShutdown
    pub fn try_send_event(
        &self,
        event: State::Event,
    ) -> Result<(), TrySendEventError<State::Event>> {
        self.event_tx.try_send(event)
    }
}

#[derive(Debug)]
pub enum NotifyError<T> {
    Closed(T),
    Full(T),
}

impl<State> RouterCtx<State>
where
    State: NotificationHandler,
{
    /// Send a notification from within the router, to be handled by the router
    /// This function is not async to prevent any possibility of deadlocking on internal sends.
    ///
    /// # Errors
    /// `NotifyError::Closed` - The router was shut down
    /// `NotifyError::Full` - No capacity was available
    pub fn notify(&self, notif: State::Notif) -> Result<(), NotifyError<State::Notif>> {
        // allow to go overcap
        match self.q.try_reserve_with_overcap(Prio::Preempt) {
            Ok(push_guard) => {
                push_guard.push(QueuedAction::new_notif(notif, None, None, None));
                Ok(())
            }
            Err(TryReserveError::Closed) => Err(NotifyError::Closed(notif)),
            Err(TryReserveError::Full) => Err(NotifyError::Full(notif)),
        }
    }
}

#[derive(Debug)]
pub enum SendInternalEventError<T> {
    Closed(T),
    Full(T),
}

impl<State> RouterCtx<State>
where
    State: InternalEventHandler,
{
    /// Send an internal event from within the router, to be handled by the router
    /// This function is not async to prevent any possibility of deadlocking on internal sends.
    ///
    /// # Errors
    /// `SendInternalEventError::Closed` - The router was shut down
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
            Err(TryReserveError::Closed) => Err(SendInternalEventError::Closed(internal_event)),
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
