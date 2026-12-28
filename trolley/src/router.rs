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

pub use context::RouterCtx;
pub use error::CallError;
pub use handle::Handle;

/// The base trait allowing a `trolley` runtime to be spawned into a `Router`,
/// asynchronously handling multiple concurrent service calls over `&self` fenced around singular service calls over `&mut self`
pub trait Spawnable: Sized + Send + Sync + 'static {
    /// Metadata type passed to `new()` constructor
    type Meta;
    /// Output type yielded from shutting down the router
    type ShutdownResult: Send;
    /// Type send from within the router to the outside world
    type Event: Send;

    /// Construct `Self` when being spawned from within a trolley runtime
    ///
    /// * `meta` - The implementing type's metadata type, used for passing arguments to this constructor
    /// * `ctx` - the [`RouterCtx`] associated with the current instance being spawned, to be optionally stored in `Self` for internal use
    #[expect(async_fn_in_trait)]
    async fn new(meta: Self::Meta, ctx: RouterCtx<Self>) -> Self;

    /// After the trolley runtime associated with this instance has been stopped, this is the final cleanup step.
    ///
    /// Single ownership over the backing state is taken and handed to this function, yielding [`Self::ShutdownResult`] to the original caller of [`Handle::shutdown`]
    #[expect(async_fn_in_trait)]
    async fn shutdown(self) -> Self::ShutdownResult;

    /// Called when any service call bails out due to a panic
    fn handle_panic(&self, panic: Box<dyn Any + Send>) {
        tracing::error!("Router panicked: {panic:?}");
    }
}

/// Describes a [Router] able to receive high-priority notifications from the outside world
///
/// Notifications are processed with `&mut self` on the backing state, and are dequeued from internal runtime
/// queues with higher priority than normal [calls](crate::traits) and (if applicable) [internal events](InternalEventHandler), so they are
/// processed as soon as in-flight operations finish and before any others are spawned from the queue
pub trait NotificationHandler: Spawnable {
    /// Type of the notification sent to/received by the `Router`
    type Notif: Send;

    /// This function is passed any notification received by the trolley runtime
    fn handle_notification(&mut self, notif: Self::Notif);
}

/// Describes a [Router] able to send events within its own runtime
///
/// Internal events are processed with `&self` on the backing state, potentially concurrently with
/// non-mutating service calls.
pub trait InternalEventHandler: Spawnable {
    /// Type of the notification sent within/received by the `Router`
    type InternalEvent: Send;

    /// This function is passed any internal event received by the trolley runtime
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
    #[expect(
        async_fn_in_trait,
        reason = "don't care about code generic over this trait, and trolley doesn't require this future to be Send (or anything else)"
    )]
    #[tracing::instrument(level = "debug", skip(meta_args))]
    async fn spawn_from_meta(
        meta_args: impl Into<Self::Meta> + Send,
        // How many Const calls can be handled at once
        max_concurrent_readers: u32,
        // Depth of the queue for events sent from the Router to the notification Receiver
        event_channel_depth: usize,
        // How many calls (and internal events, if applicable) can be queued at once, from Handle::call()
        call_queue_depth: usize,
        // How many notifications can be queued at once, from Handle::notify()
        notif_queue_depth: usize,
        // How many calls/notifications (for their respective queues) can be internally queued from Ctx::send_internal and Ctx::notify()
        internal_loopback_queue_depth: Option<usize>,
    ) -> (Handle<Self>, events::Receiver<<Self as Spawnable>::Event>) {
        let (event_tx, event_rx) = mpsc::channel(event_channel_depth);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        let alive = Arc::new(());
        let weak_alive = Arc::downgrade(&alive);

        let q = SharedActionQueue::new(AsymQueue::new(
            call_queue_depth,
            notif_queue_depth,
            internal_loopback_queue_depth,
        ));
        tokio::spawn(runtime_main(
            Self::new(meta_args.into(), RouterCtx::new(event_tx, q.clone())).await,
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
