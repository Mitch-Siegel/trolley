use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use tokio::task;
use trolley::{
    InternalEventHandler, NotificationHandler, Router, Spawnable, events, router::RouterCtx,
};

#[derive(Router)]
struct InternalEventAndNotifHandler {
    n_internal_events: Arc<AtomicUsize>,
    n_notifs: Arc<AtomicUsize>,
}

struct InternalEventAndNotifHandlerParams {
    n_internal_events: Arc<AtomicUsize>,
    n_notifs: Arc<AtomicUsize>,
}

impl Spawnable for InternalEventAndNotifHandler {
    type Event = ();
    type Params = InternalEventAndNotifHandlerParams;
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(params: Self::Params, ctx: RouterCtx<Self>) -> Self {
        ctx.send_internal_event(234).unwrap();

        Self {
            n_internal_events: params.n_internal_events,
            n_notifs: params.n_notifs,
        }
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

#[allow(unused)]
async fn make_service_provider(
    n_internal_events: Arc<AtomicUsize>,
    n_notifs: Arc<AtomicUsize>,
) -> (
    InternalEventAndNotifHandlerHandle,
    events::Receiver<<InternalEventAndNotifHandler as Spawnable>::Event>,
) {
    InternalEventAndNotifHandler::spawn(
        InternalEventAndNotifHandlerParams {
            n_internal_events,
            n_notifs,
        },
        1,
        1,
        1,
        1,
        None,
    )
    .await
}

impl NotificationHandler for InternalEventAndNotifHandler {
    type Notif = usize;

    fn handle_notification(&mut self, notif: Self::Notif) {
        self.n_notifs.fetch_add(notif, Ordering::Relaxed);
    }
}

impl InternalEventHandler for InternalEventAndNotifHandler {
    type InternalEvent = usize;

    fn handle_internal_event(&self, internal_event: Self::InternalEvent) {
        self.n_internal_events
            .fetch_add(internal_event, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn both_internalevent_and_notif() {
    let n_internal_events = Arc::new(AtomicUsize::new(0));
    let n_notifs = Arc::new(AtomicUsize::new(0));

    let (handle, _events) =
        make_service_provider(n_internal_events.clone(), n_notifs.clone()).await;

    assert_eq!(n_internal_events.load(Ordering::Relaxed), 0);
    assert_eq!(n_notifs.load(Ordering::Relaxed), 0);

    task::yield_now().await;
    assert_eq!(n_internal_events.load(Ordering::Relaxed), 234);
    assert_eq!(n_notifs.load(Ordering::Relaxed), 0);

    handle.notify(123).await.unwrap();
    task::yield_now().await;

    assert_eq!(n_internal_events.load(Ordering::Relaxed), 234);
    assert_eq!(n_notifs.load(Ordering::Relaxed), 123);

    handle.shutdown().await;
}
