//! The router module describes the traits that a type must implement to support running under a trolley runtime, and the types used for interaction with the runtime
//! FUTURE: improve docs

use std::{any::Any, sync::Arc};

use tokio::sync::{mpsc, oneshot};

use crate::{
    events,
    runtime::{AsymQueue, SharedActionQueue, runtime_main},
};

pub(crate) mod context;
/// Errors which can occur in the normal operation of a router
pub mod error;
pub mod handle;

pub use context::{InternalNotifyError, RouterCtx, SendInternalEventError};
pub use error::CallError;
pub use handle::Handle;

/// The base trait allowing a `trolley` runtime to be spawned into a `Router`,
/// asynchronously handling multiple concurrent service calls over `&self` fenced around singular service calls over `&mut self`
pub trait Spawnable: Sized + Send + Sync + 'static {
    /// Parameter data type passed to `new()` constructor
    type Params;
    /// Output type yielded from shutting down the router
    type ShutdownResult: Send;
    /// Type send from within the router to the outside world
    type Event: Send;

    /// Construct `Self` when being spawned from within a trolley runtime
    ///
    /// * `params` - Type used for passing arguments to this constructor
    /// * `ctx` - the [`RouterCtx`] associated with the current instance being spawned, to be optionally stored in `Self` for internal use
    ///
    /// # Panics
    /// A panic propagates to the task awaiting spawn, router is not started.
    #[expect(async_fn_in_trait)]
    async fn new(params: Self::Params, ctx: RouterCtx<Self>) -> Self;

    /// After the trolley runtime associated with this instance has been stopped, this is the final cleanup step.
    ///
    /// Single ownership over the backing state is taken and handed to this function, yielding [`Self::ShutdownResult`] to the original caller of [`Handle::shutdown`]
    ///
    /// # Panics
    /// A panic propagates to the task awaiting [`Handle::shutdown()`] and the [`Self::ShutdownResult`] is lost
    #[expect(async_fn_in_trait)]
    async fn shutdown(self) -> Self::ShutdownResult;

    /// Not used yet
    /// FUTURE: Called when any service call bails out due to a panic.
    fn handle_panic(&self, panic: Box<dyn Any + Send>) {
        tracing::error!("Router panicked: {panic:?}");
    }
}

/// Describes a [Router] able to receive high-priority notifications from the outside world
///
/// Notifications are processed with `&mut self` on the backing state, and are dequeued from internal runtime
/// queues with higher priority than normal [calls](crate::traits). This means notifications are processed as
/// soon as in-flight operations finish and before any more queued calls are spawned from the queue
pub trait NotificationHandler: Spawnable {
    /// Type of the notification sent to/received by the `Router`
    type Notif: Send;

    /// This function is passed any notification received by the trolley runtime
    ///
    /// # Panics
    /// Aborts only the task handling this notification. The notification sender is not told, and the [Router] keeps running.
    /// Any partial state modifications are persisted.
    fn handle_notification(&mut self, notif: Self::Notif);
}

/// Describes a [Router] able to send events within its own runtime
///
/// Internal events are processed with `&self` on the backing state, and are dequeued from internal runtime
/// queues with higher priority than normal [calls](crate::traits), so they are processed as soon as a read
/// permit on the backing state can be obtained, potentially concurrently with non-mutating service calls.
pub trait InternalEventHandler: Spawnable {
    /// Type of the internal event sent within/received by the `Router`
    type InternalEvent: Send;

    /// This function is passed any internal event received by the trolley runtime
    ///
    /// # Panics
    /// Aborts only the task handling this internal event. The internal event sender is not told, and the [Router] keeps running.
    /// Any partial state modifications are persisted.
    fn handle_internal_event(&self, internal_event: Self::InternalEvent);
}

/// This trait describes a [Spawnable] type that has had codegen run on it to support plumbing and running calls concurrently through a handle type
///
/// This trait is "sealed by convention" It should only ever be derived with `#[derive(Router)]` on a type which implements [Spawnable]
/// It can't be made actually sealed as it needs to be fully in-scope at the derive site so generated code inherits the same visibility as the implementing type
pub trait Router: Spawnable {
    /// Spawn a runtime associated with handling service calls and sending events
    /// (handling notifications and internal events if appplicable too)
    /// This runtime runs indefinitely until shut down manually by calling `Handle<Self>::shutdown()`
    ///
    /// * `params` - Arguments passed directly to [`Spawnable::new`] to construct the backing state object
    /// * `max_concurrent_readers` - (up to) How many Const operations can be handled at once
    /// * `event_channel_depth` - Depth of the queue for events sent from the Router to the event Receiver
    /// * `call_queue_depth` - How many calls can be queued at once, from [`Handle::call()`]
    /// * `priority_queue_depth` - How many notifications can be queued at once, from [`Handle::notify()`]
    /// * `internal_loopback_queue_depth` - How many additional internally-retransmitted notifications/internal events (if applicable) may be sent from within the router's handler functions, to itself
    ///     This limit is additive on top of `priority_queue_depth`, which is used by the outside world when notifying the Router. `None` means unlimited. This additional limit holds for the entire
    ///     lifetime of the router, including any sends conducted from within [`Spawnable::new`]
    ///
    /// # Panics
    /// - If `event_channel_depth` is 0
    /// - If called outside a tokio runtime
    /// - If [`Spawnable::new`] panics
    /// - If any of `max_concurrent_readers`, `event_channel_depth`, `call_queue_depth`, or `priority_queue_depth` == 0
    #[expect(
        async_fn_in_trait,
        reason = "don't care about code generic over this trait, and trolley doesn't require this future to be Send (or anything else)"
    )]
    #[tracing::instrument(level = "debug", skip(params))]
    async fn spawn_from_params(
        params: impl Into<Self::Params> + Send,
        max_concurrent_readers: u32,
        event_channel_depth: usize,
        call_queue_depth: usize,
        priority_queue_depth: usize,
        internal_loopback_queue_depth: Option<usize>,
    ) -> (Handle<Self>, events::Receiver<<Self as Spawnable>::Event>) {
        assert_ne!(
            max_concurrent_readers, 0,
            "max_concurrent_readers must be > 0"
        );
        assert_ne!(event_channel_depth, 0, "event_channel_depth must be > 0");
        assert_ne!(call_queue_depth, 0, "call_queue_depth must be > 0");
        assert_ne!(priority_queue_depth, 0, "priority_queue_depth must be > 0");

        let (event_tx, event_rx) = mpsc::channel(event_channel_depth);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        let alive = Arc::new(());
        let weak_alive = Arc::downgrade(&alive);

        let q = SharedActionQueue::new(AsymQueue::new(
            call_queue_depth,
            priority_queue_depth,
            internal_loopback_queue_depth,
        ));
        tokio::spawn(runtime_main(
            Self::new(
                params.into(),
                RouterCtx::new(events::Sender::new(event_tx), q.clone()),
            )
            .await,
            max_concurrent_readers,
            q.clone(),
            shutdown_rx,
        ));

        let handle = Handle::new(q, shutdown_tx, weak_alive.clone());
        let event_receiver = events::Receiver::new(event_rx, weak_alive);

        (handle, event_receiver)
    }
    // FUTURE: default behavior on last handle drop should be to drain queues and shut down
}
