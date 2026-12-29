use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use tokio::task;
use trolley::{NotificationHandler, Router, Spawnable, events, router::RouterCtx};

#[derive(Router)]
struct OnlyNotifHandler {
    n_notifs: Arc<AtomicUsize>,
}

struct OnlyNotifHandlerParams {
    n_notifs: Arc<AtomicUsize>,
}

impl Spawnable for OnlyNotifHandler {
    type Params = OnlyNotifHandlerParams;
    type ShutdownResult = ();
    type Event = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(params: Self::Params, _ctx: RouterCtx<Self>) -> Self {
        Self {
            n_notifs: params.n_notifs,
        }
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

async fn make_service_provider(
    n_notifs: Arc<AtomicUsize>,
) -> (
    OnlyNotifHandlerHandle,
    events::Receiver<<OnlyNotifHandler as Spawnable>::Event>,
) {
    OnlyNotifHandler::spawn(OnlyNotifHandlerParams { n_notifs }, 1, 1, 1, 1, None).await
}

impl NotificationHandler for OnlyNotifHandler {
    type Notif = usize;

    fn handle_notification(&mut self, notif: Self::Notif) {
        self.n_notifs.fetch_add(notif, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn only_notif() {
    let n_notifs = Arc::new(AtomicUsize::new(0));

    let (handle, _events) = make_service_provider(n_notifs.clone()).await;

    assert_eq!(n_notifs.load(Ordering::Relaxed), 0);

    task::yield_now().await;
    assert_eq!(n_notifs.load(Ordering::Relaxed), 0);

    handle.notify(123).await.unwrap();
    task::yield_now().await;

    assert_eq!(n_notifs.load(Ordering::Relaxed), 123);

    handle.shutdown().await;
}
