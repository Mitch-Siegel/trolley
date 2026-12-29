use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use tokio::task;
use trolley::{InternalEventHandler, Router, Spawnable, events, router::RouterCtx};

#[derive(Router)]
struct OnlyInternalEventHandler {
    n_internal_events: Arc<AtomicUsize>,
}

struct OnlyInternalEventHandlerParams {
    n_internal_events: Arc<AtomicUsize>,
}

impl Spawnable for OnlyInternalEventHandler {
    type Params = OnlyInternalEventHandlerParams;
    type Event = ();
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(params: Self::Params, ctx: RouterCtx<Self>) -> Self {
        ctx.send_internal_event(234).unwrap();

        Self {
            n_internal_events: params.n_internal_events,
        }
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

#[allow(unused)]
async fn make_service_provider(
    n_internal_events: Arc<AtomicUsize>,
) -> (
    OnlyInternalEventHandlerHandle,
    events::Receiver<<OnlyInternalEventHandler as Spawnable>::Event>,
) {
    OnlyInternalEventHandler::spawn(
        OnlyInternalEventHandlerParams { n_internal_events },
        1,
        1,
        1,
        1,
        None,
    )
    .await
}

impl InternalEventHandler for OnlyInternalEventHandler {
    type InternalEvent = usize;

    fn handle_internal_event(&self, internal_event: Self::InternalEvent) {
        self.n_internal_events
            .fetch_add(internal_event, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn only_internalevent() {
    let n_internal_events = Arc::new(AtomicUsize::new(0));

    let (handle, _events) = make_service_provider(n_internal_events.clone()).await;

    assert_eq!(n_internal_events.load(Ordering::Relaxed), 0);

    task::yield_now().await;
    assert_eq!(n_internal_events.load(Ordering::Relaxed), 234);

    handle.shutdown().await;
}
