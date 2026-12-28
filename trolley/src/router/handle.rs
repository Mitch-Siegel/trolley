use std::{
    any::Any,
    fmt, marker,
    sync::{Arc, Weak},
};

use tokio::{
    sync::{RwLock, oneshot},
    time::{self, Instant},
};
use tracing::instrument;

use crate::{
    Service, ServiceMut,
    router::{CallError, NotificationHandler, Router, Spawnable},
    runtime::{Prio, QueuedAction, SharedActionQueue, asymmetric_queue::TryPushError},
};

pub(crate) type ShutdownDoneTx<State> = oneshot::Sender<State>;

/// User-facing type which describes the interface to call a running [Router], returned by spawning the router
pub struct Handle<State>
where
    State: Router,
{
    q: SharedActionQueue<State>,
    // FUTURE: monitoring/diagnostics:
    // FUTURE: call queue depth monitoring
    // FUTURE: notif queue depth monitoring
    // FUTURE: internal event queue depth monitoring
    // FUTURE: event queue depth monitoring
    // FUTURE: time statistics (per call type and total?)
    shutdown_channel: Arc<RwLock<Option<oneshot::Sender<ShutdownDoneTx<State>>>>>,
    alive: Weak<()>,
    _state: marker::PhantomData<State>,
}

impl<State> Handle<State>
where
    State: Router,
{
    pub(crate) fn new(
        q: SharedActionQueue<State>,
        shutdown_tx: oneshot::Sender<ShutdownDoneTx<State>>,
        alive: Weak<()>,
    ) -> Self {
        Self {
            q,
            shutdown_channel: Arc::new(RwLock::new(Some(shutdown_tx))),
            alive,
            _state: marker::PhantomData,
        }
    }
}

impl<State> Clone for Handle<State>
where
    State: Router,
{
    fn clone(&self) -> Self {
        Self {
            q: self.q.clone(),
            shutdown_channel: self.shutdown_channel.clone(),
            alive: self.alive.clone(),
            _state: marker::PhantomData,
        }
    }
}

#[derive(Debug)]
pub enum NotifyError {
    RouterShutdown,
}

#[derive(Debug)]
pub enum TryNotifyError<T> {
    RouterShutdown(T),
    Full(T),
}

type Duration = time::Duration;

fn calc_timeouts(
    queue_timeout: Option<Duration>,
    state_timeout: Option<Duration>,
    execute_timeout: Option<Duration>,
) -> (Option<Instant>, Option<Instant>, Option<Instant>) {
    let mut end = Instant::now();

    let queue_timeout = queue_timeout.map(|d| {
        end += d;
        end
    });

    let state_timeout = state_timeout.map(|d| {
        end += d;
        end
    });

    let execute_timeout = execute_timeout.map(|d| {
        end += d;
        end
    });

    (queue_timeout, state_timeout, execute_timeout)
}

impl<State> Handle<State>
where
    State: Router,
{
    /// Shut down the running router, waiting for all in-flight operations to dequeue, acquire state, and finish executing (or time out)
    pub async fn shutdown(self) -> <State as Spawnable>::ShutdownResult {
        let (state_tx, state_rx) = oneshot::channel();

        self.shutdown_channel
            .write()
            .await
            .take()
            .unwrap()
            .send(state_tx)
            .unwrap_or_else(|_| panic!("unable to send shutdown message"));

        let state = state_rx.await.unwrap();
        state.shutdown().await
    }

    /// For some `Input` which `State` implements [Service] on, enqueue a call to that [Service] with the specified timeouts
    ///
    /// * `input` - Type for which `State` implements [Service]
    /// * `queue_timeout` - How long the call may wait before being dequeued (None = forever)
    /// * `state_timeout` - How long after dequeue (or initial call if `queue_timeout` is None) to wait to acquire the lock read guard on `State`
    /// * `execute_timeout` - How long after lock guard acquisition (or `queue_timeout` if `state_timeout` is None, otherwise initial call if both are `None`) to wait for the call to complete after it starts executing
    #[instrument(level = "trace", skip(input))]
    pub async fn call<Input>(
        &self,
        input: Input,
        queue_timeout: Option<Duration>,
        state_timeout: Option<Duration>,
        execute_timeout: Option<Duration>,
    ) -> Result<<State as Service<Input>>::Output, CallError>
    where
        State: Service<Input>,
        Input: Send + 'static,
        <State as Service<Input>>::Output: Send,
    {
        let (qt, st, et) = calc_timeouts(queue_timeout, state_timeout, execute_timeout);

        let (action, rsp_rx) = QueuedAction::new_call(input, qt, st, et);
        // TODO: use result
        let _ = self.q.push(Prio::Normal, action).await;
        // impossible to panic because of drop-guarded sender
        rsp_rx.await.unwrap()
    }

    #[instrument(level = "trace")]
    pub async fn call_mut<Input>(
        &self,
        input: Input,
        queue_timeout: Option<Duration>,
        state_timeout: Option<Duration>,
        execute_timeout: Option<Duration>,
    ) -> Result<<State as ServiceMut<Input>>::Output, CallError>
    where
        State: ServiceMut<Input>,
        Input: fmt::Debug + Send + 'static,
        <State as ServiceMut<Input>>::Output: Send,
    {
        let (qt, st, et) = calc_timeouts(queue_timeout, state_timeout, execute_timeout);

        let (action, rsp_rx) = QueuedAction::new_call_mut(input, qt, st, et);
        // TODO: handle result
        let _ = self.q.push(Prio::Normal, action).await;
        // impossible to panic because of drop-guarded sender
        rsp_rx.await.unwrap()
    }
}

impl<State> Handle<State>
where
    State: Router + NotificationHandler,
{
    pub async fn notify(&self, notif: State::Notif) -> Result<(), NotifyError> {
        let action = QueuedAction::new_notif(notif, None, None, None);
        // TODO: handle result
        let _ = self.q.push(Prio::Preempt, action).await;
        Ok(())
    }

    pub fn try_notify(&self, notif: State::Notif) -> Result<(), TryNotifyError<State::Notif>> {
        let action = QueuedAction::new_notif(notif, None, None, None);

        match self.q.try_push(Prio::Preempt, action) {
            Ok(()) => Ok(()),
            Err(TryPushError::Closed(action)) => {
                let runnable: Box<dyn Any> = action.take_runnable();
                let notif: State::Notif = *runnable.downcast().unwrap();
                Err(TryNotifyError::RouterShutdown(notif))
            }
            Err(TryPushError::Full(action)) => {
                let runnable: Box<dyn Any> = action.take_runnable();
                let notif: State::Notif = *runnable.downcast().unwrap();
                Err(TryNotifyError::Full(notif))
            }
        }
    }
}

impl<State> fmt::Debug for Handle<State>
where
    State: Router,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "router handle")
    }
}
