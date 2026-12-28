use tokio::sync::mpsc::{
    self,
    error::{SendError, TrySendError},
};

use crate::{
    Router,
    router::{InternalEventHandler, NotificationHandler, Spawnable},
    runtime::{Prio, QueuedAction, SharedActionQueue, asymmetric_queue::TryPushError},
};

pub struct RouterCtx<State>
where
    State: Spawnable,
{
    event_tx: mpsc::Sender<State::Event>,
    q: SharedActionQueue<State>,
}

impl<State> RouterCtx<State>
where
    State: Spawnable,
{
    #[must_use]
    pub(crate) const fn new(
        event_tx: mpsc::Sender<State::Event>,
        q: SharedActionQueue<State>,
    ) -> Self {
        Self { event_tx, q }
    }

    #[tracing::instrument(level = "trace", skip(self, event))]
    // TODO: remove tokio type
    pub async fn send_event(&self, event: State::Event) -> Result<(), SendError<State::Event>> {
        self.event_tx.send(event).await
    }

    #[tracing::instrument(level = "trace", skip(self, event))]
    // TODO: remove tokio type
    pub fn try_send_event(&self, event: State::Event) -> Result<(), TrySendError<State::Event>> {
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
    /// This function is not async to prevent any possibility of deadlocking on internal sends.
    pub fn notify(&self, notif: State::Notif) -> Result<(), NotifyError<State::Notif>> {
        let action = QueuedAction::new_notif(notif, None, None, None);

        // allow to go overcap
        match self.q.try_push_with_overcap(Prio::Preempt, action) {
            Ok(()) => Ok(()),
            Err(TryPushError::Closed(action)) => Err(NotifyError::Closed(
                *(action.take_runnable().downcast().unwrap()),
            )),
            Err(TryPushError::Full(action)) => Err(NotifyError::Full(
                *(action.take_runnable().downcast()).unwrap(),
            )),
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
    /// This function is not async to prevent any possibility of deadlocking on internal sends.
    pub fn send_internal_event(
        &self,
        internal_event: State::InternalEvent,
    ) -> Result<(), SendInternalEventError<State::InternalEvent>> {
        let action = QueuedAction::new_internal_event(internal_event, None, None, None);

        // allow to go overcap
        match self.q.try_push_with_overcap(Prio::Preempt, action) {
            Ok(()) => Ok(()),
            Err(TryPushError::Closed(action)) => Err(SendInternalEventError::Closed(
                *(action.take_runnable().downcast()).unwrap(),
            )),
            Err(TryPushError::Full(action)) => Err(SendInternalEventError::Full(
                *(action.take_runnable().downcast()).unwrap(),
            )),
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
