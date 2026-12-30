//! The user-facing type and supporting machinery for communicating with a router
//! Typically wrapped by a proc-macro generated outer handle type specific to the router type

use std::{
    error, fmt, marker,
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
    runtime::{
        Prio, QueuedAction, SharedActionQueue,
        asymmetric_queue::{ReserveError, TryReserveError},
    },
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

/// Returned from [`Handle::notify`]
pub enum NotifyError<T> {
    /// Router was shut down
    RouterShutdown(T),
}

impl<T> fmt::Debug for NotifyError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "RouterShutdown(...)"),
        }
    }
}

impl<T> fmt::Display for NotifyError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "router was shut down"),
        }
    }
}

impl<T> error::Error for NotifyError<T> {}

/// Returned from [`Handle::try_notify`]
#[derive(PartialEq, Eq)]
pub enum TryNotifyError<T> {
    /// Router was shut down
    RouterShutdown(T),
    /// Notification queue full
    Full(T),
}

impl<T> fmt::Debug for TryNotifyError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "RouterShutdown(...)"),
            Self::Full(_) => write!(f, "Full(...)"),
        }
    }
}

impl<T> fmt::Display for TryNotifyError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterShutdown(_) => write!(f, "router was shut down"),
            Self::Full(_) => write!(f, "notification channel full"),
        }
    }
}

impl<T> error::Error for TryNotifyError<T> {}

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
    ///
    /// # Panics
    /// If `State`'s implementation of [`Spawnable::shutdown()`] panics
    /// If the router was already shut down from elsewhere
    pub async fn shutdown(self) -> <State as Spawnable>::ShutdownResult {
        let (state_tx, state_rx) = oneshot::channel();

        self.shutdown_channel
            .write()
            .await
            .take()
            .unwrap()
            .send(state_tx)
            .unwrap_or_else(|_| unreachable!("internal shutdown rx dropped"));

        let state = state_rx.await.unwrap();
        state.shutdown().await
    }

    /// For some `Input` which `State` implements [Service] on, enqueue a call to that [Service] with the specified timeouts
    ///
    /// * `input` - Type for which `State` implements [Service]
    /// * `queue_timeout` - How long the call may wait before being dequeued (None = forever)
    /// * `state_timeout` - How long after dequeue (or initial call if `queue_timeout` is None) to wait to acquire the lock read guard on `State`
    /// * `execute_timeout` - How long after lock guard acquisition (or `queue_timeout` if `state_timeout` is None, otherwise initial call if both are `None`) to wait for the call to complete after it starts executing
    ///
    /// # Errors
    /// `CallError::Timeout` - if the call times out
    /// `CallError::RouterShutdown` - if the router is shut down before the call can be executed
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
        let push_guard = self
            .q
            .reserve(Prio::Normal)
            .await
            .map_err(|_| CallError::RouterShutdown)?;
        push_guard.push(action);

        // impossible to panic because of drop-guarded sender
        rsp_rx.await.unwrap()
    }

    /// For some `Input` which `State` implements [`ServiceMut`] on, enqueue a call to that [`ServiceMut`] with the specified timeouts
    ///
    /// * `input` - Type for which `State` implements [`ServiceMut`]
    /// * `queue_timeout` - How long the call may wait before being dequeued (None = forever)
    /// * `state_timeout` - How long after dequeue (or initial call if `queue_timeout` is None) to wait to acquire the lock write guard on `State`
    /// * `execute_timeout` - How long after lock guard acquisition (or `queue_timeout` if `state_timeout` is None, otherwise initial call if both are `None`) to wait for the call to complete after it starts executing
    ///
    /// # Errors
    /// `CallError::Timeout` - if the call times out
    /// `CallError::RouterShutdown` - if the router is shut down before the call can be executed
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
        let push_guard = self
            .q
            .reserve(Prio::Normal)
            .await
            .map_err(|_| CallError::RouterShutdown)?;
        push_guard.push(action);

        // impossible to panic because of drop-guarded sender
        rsp_rx.await.unwrap()
    }
}

impl<State> Handle<State>
where
    State: Router + NotificationHandler,
{
    /// Send a notification to the router, waiting for capacity if it's not available
    ///
    /// # Errors
    /// [`NotifyError::RouterShutdown`] - when Router has been shut down
    pub async fn notify(&self, notif: State::Notif) -> Result<(), NotifyError<State::Notif>> {
        match self.q.reserve(Prio::Preempt).await {
            Ok(push_guard) => {
                push_guard.push(QueuedAction::new_notif(notif, None, None, None));
                Ok(())
            }
            Err(ReserveError::Closed) => Err(NotifyError::RouterShutdown(notif)),
        }
    }

    /// Send a notification to the router, returning immediately if no capacity is available
    ///
    /// # Errors
    /// [`TryNotifyError::Full`] - when the internal queue is at capacity
    /// [`TryNotifyError::RouterShutdown`] - when Router has been shut down
    pub fn try_notify(&self, notif: State::Notif) -> Result<(), TryNotifyError<State::Notif>> {
        match self.q.try_reserve(Prio::Preempt) {
            Ok(push_guard) => {
                push_guard.push(QueuedAction::new_notif(notif, None, None, None));
                Ok(())
            }
            Err(TryReserveError::Closed) => Err(TryNotifyError::RouterShutdown(notif)),
            Err(TryReserveError::Full) => Err(TryNotifyError::Full(notif)),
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
