use std::sync::Arc;

use tokio::{sync::oneshot, time};

use crate::{
    InternalEventHandler, NotificationHandler, Router, Service, ServiceMut,
    router::{CallError, error::Timeout},
    runtime::in_flight::InFlight,
};

pub(crate) mod routed;
use routed::QueuedRunnable;

type Instant = time::Instant;

#[cfg(test)]
mod tests;

pub(crate) mod asymmetric_queue;
pub(super) use asymmetric_queue::AsymQueue;
pub(super) mod in_flight;

pub(crate) use asymmetric_queue::Prio;

mod notifying_rw_lock;
use notifying_rw_lock::NotifyingRwLock;

pub(crate) struct QueuedAction<State> {
    runnable: QueuedRunnable<State>,
    dequeue_deadline: Option<Instant>,
    state_deadline: Option<Instant>,
    exec_deadline: Option<Instant>,
}

impl<State> QueuedAction<State> {
    pub(crate) fn new_call<Input>(
        input: Input,
        dequeue_deadline: Option<Instant>,
        state_deadline: Option<Instant>,
        exec_deadline: Option<Instant>,
    ) -> (Self, oneshot::Receiver<Result<State::Output, CallError>>)
    where
        Input: Send,
        State: Service<Input>,
    {
        let (call, rsp_rx) = routed::ServiceCall::new(input);

        (
            Self {
                runnable: QueuedRunnable::Const(Box::new(call)),
                dequeue_deadline,
                state_deadline,
                exec_deadline,
            },
            rsp_rx,
        )
    }

    pub(crate) fn new_call_mut<Input>(
        input: Input,
        dequeue_deadline: Option<Instant>,
        state_deadline: Option<Instant>,
        exec_deadline: Option<Instant>,
    ) -> (Self, oneshot::Receiver<Result<State::Output, CallError>>)
    where
        Input: Send,
        State: ServiceMut<Input>,
    {
        let (call, rsp_rx) = routed::ServiceCallMut::new(input);

        (
            Self {
                runnable: QueuedRunnable::Mut(Box::new(call)),
                dequeue_deadline,
                state_deadline,
                exec_deadline,
            },
            rsp_rx,
        )
    }

    pub(crate) fn new_notif<Notif>(
        notif: Notif,
        dequeue_deadline: Option<Instant>,
        state_deadline: Option<Instant>,
        exec_deadline: Option<Instant>,
    ) -> Self
    where
        State: NotificationHandler<Notif = Notif>,
    {
        let notif = routed::Notification::new(notif);

        Self {
            runnable: QueuedRunnable::Mut(Box::new(notif)),
            dequeue_deadline,
            state_deadline,
            exec_deadline,
        }
    }

    pub(crate) fn new_internal_event<InternalEvent>(
        internal_event: InternalEvent,
        dequeue_deadline: Option<Instant>,
        state_deadline: Option<Instant>,
        exec_deadline: Option<Instant>,
    ) -> Self
    where
        State: InternalEventHandler<InternalEvent = InternalEvent>,
    {
        let internal_event = routed::InternalEvent::new(internal_event);

        Self {
            runnable: QueuedRunnable::Const(Box::new(internal_event)),
            dequeue_deadline,
            state_deadline,
            exec_deadline,
        }
    }
}

impl<State> QueuedAction<State>
where
    State: Send + Sync + 'static,
{
    fn precheck_timeouts(&self) -> Result<(), Timeout> {
        let now = time::Instant::now();
        if let Some(dequeue_deadline) = self.dequeue_deadline
            && now > dequeue_deadline
        {
            return Err(Timeout::Dequeue);
        }

        if let Some(state_deadline) = self.state_deadline
            && now > state_deadline
        {
            return Err(Timeout::AcquireState);
        }

        if let Some(exec_deadline) = self.exec_deadline
            && now > exec_deadline
        {
            return Err(Timeout::Execute);
        }

        Ok(())
    }

    pub(in crate::runtime) fn try_spawn(
        self,
        state_handle: &NotifyingRwLock<State>,
        in_flight: &InFlight,
    ) -> Result<(), Self> {
        if let Err(t) = self.precheck_timeouts() {
            tokio::spawn(self.runnable.on_error(CallError::Timeout(t)));
            return Ok(());
        }

        let Self {
            runnable,
            dequeue_deadline,
            state_deadline,
            exec_deadline,
        } = self;

        match runnable.try_acquire_state(state_handle, state_deadline) {
            Ok(Some(ready)) => {
                let token = in_flight.start();
                tokio::spawn(async move {
                    let _token = token;
                    ready.run(exec_deadline).await;
                });
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(requeue) => Err(Self {
                runnable: requeue,
                dequeue_deadline,
                state_deadline,
                exec_deadline,
            }),
        }
    }
}

pub(crate) type SharedActionQueue<State> = Arc<AsymQueue<QueuedAction<State>>>;

fn handle_queue_wakeup<State>(
    q: &SharedActionQueue<State>,
    state_handle: &NotifyingRwLock<State>,
    in_flight: &InFlight,
) where
    State: Send + Sync + 'static,
{
    // potentially handle more than one queue item per wakeup
    loop {
        // make sure we have an item
        let Some((guard, action)) = q.try_pop() else {
            return;
        };

        // if we can't spawn this item, we can't move on to other ones ordered after it
        // includes if we can't spawn because max concurrency, or if we are waiting on a writer to release
        if let Err(requeue) = action.try_spawn(state_handle, in_flight) {
            guard.emplace(requeue);
            return;
        }
    }
}

pub(crate) async fn runtime_main<State>(
    state: State,
    n_concurrent: u32,
    q: SharedActionQueue<State>,
    mut shutdown_rx: oneshot::Receiver<oneshot::Sender<State>>,
) where
    State: Router,
{
    let on_push = q.on_push();
    let state_handle = Arc::new(NotifyingRwLock::with_max_readers(state, n_concurrent));
    let in_flight = InFlight::new();

    let shutdown_tx = loop {
        tokio::select! {
            () = on_push.notified()  => {
                handle_queue_wakeup(&q, &state_handle, &in_flight);
            }
            () = state_handle.wait_for_guard_drop() => {
                handle_queue_wakeup(&q, &state_handle, &in_flight);
            }
            Ok(shutdown) = &mut shutdown_rx => {
                if q.close().is_err() {
                    tracing::error!("shared action queue was already closed(!)");
                }

                break shutdown;

            }
        }
    };

    in_flight.wait_idle().await;

    let state = Arc::into_inner(state_handle).unwrap().into_inner();
    shutdown_tx
        .send(state)
        .unwrap_or_else(|_| panic!("unable to send state back after shutdown"));
}
