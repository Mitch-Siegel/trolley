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

struct OnlyNotifHandlerMeta {
    n_notifs: Arc<AtomicUsize>,
}

impl Spawnable for OnlyNotifHandler {
    type Event = ();
    type Meta = OnlyNotifHandlerMeta;
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(meta: Self::Meta, _ctx: RouterCtx<Self>) -> Self {
        Self {
            n_notifs: meta.n_notifs,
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
    OnlyNotifHandler::spawn(OnlyNotifHandlerMeta { n_notifs }, 1, 1, 1, 1, None).await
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
