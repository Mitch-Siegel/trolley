use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::time;
use trolley::{InternalEventHandler, NotificationHandler, Router, Spawnable, router::RouterCtx};

const MAX_CAP: usize = 10;
const DEADLOCK_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Router)]
struct PastCapTester {
    ctx: RouterCtx<Self>,
    n_internal_events: Arc<AtomicUsize>,
    n_notifs: Arc<AtomicUsize>,
}

struct PastCapTesterParams {
    send_from_new: bool,
    n_internal_events: Arc<AtomicUsize>,
    n_notifs: Arc<AtomicUsize>,
}

impl Spawnable for PastCapTester {
    type Params = PastCapTesterParams;
    type ShutdownResult = ();
    type Event = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(params: Self::Params, ctx: RouterCtx<Self>) -> Self {
        if params.send_from_new {
            for _ in 0..MAX_CAP {
                assert!(ctx.send_internal_event(1).is_ok());
                assert!(ctx.notify(None).is_ok());
            }
        }

        Self {
            ctx,
            n_internal_events: params.n_internal_events,
            n_notifs: params.n_notifs,
        }
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

impl NotificationHandler for PastCapTester {
    // Some(n) => retransmit n notifs AND externalevents, count 1 notif
    // None => count 1 notif and do nothing
    type Notif = Option<usize>;

    fn handle_notification(&mut self, notif: Self::Notif) {
        if let Some(retransmit) = notif {
            for _ in 0..retransmit {
                assert!(self.ctx.send_internal_event(1).is_ok());
                assert!(self.ctx.notify(None).is_ok());
            }
        }
        self.n_notifs.fetch_add(1, Ordering::Relaxed);
    }
}

impl InternalEventHandler for PastCapTester {
    type InternalEvent = usize;

    fn handle_internal_event(&self, internal_event: Self::InternalEvent) {
        self.n_internal_events
            .fetch_add(internal_event, Ordering::Relaxed);
    }
}

async fn wait_for(counter: &AtomicUsize, expected: usize) {
    time::timeout(DEADLOCK_TIMEOUT, async {
        while counter.load(Ordering::Relaxed) < expected {
            time::sleep(DEADLOCK_TIMEOUT.div_f32(100.0)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {expected}, got {}: deadlock or send got lost",
            counter.load(Ordering::Relaxed)
        )
    });
}

async fn spawn(send_from_new: bool) -> (PastCapTesterHandle, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let n_internal_events = Arc::new(AtomicUsize::new(0));
    let n_notifs = Arc::new(AtomicUsize::new(0));

    let params = PastCapTesterParams {
        send_from_new,
        n_internal_events: n_internal_events.clone(),
        n_notifs: n_notifs.clone(),
    };

    let (handle, _events) = time::timeout(
        DEADLOCK_TIMEOUT,
        PastCapTester::spawn(params, 1, 1, 1, 1, None),
    )
    .await
    .expect("spawn deadlocked");

    (handle, n_internal_events, n_notifs)
}

#[tokio::test]
async fn context_sends_past_cap_from_new() {
    let (handle, n_internal_events, n_notifs) = spawn(true).await;

    wait_for(&n_internal_events, MAX_CAP).await;
    wait_for(&n_notifs, MAX_CAP).await;

    handle.shutdown().await;
}

#[tokio::test]
async fn context_sends_past_cap_from_handler() {
    let (handle, n_internal_events, n_notifs) = spawn(false).await;

    time::timeout(DEADLOCK_TIMEOUT, handle.notify(Some(MAX_CAP)))
        .await
        .expect("notify deadlocked")
        .unwrap();

    wait_for(&n_internal_events, MAX_CAP).await;
    wait_for(&n_notifs, MAX_CAP + 1).await;

    handle.shutdown().await;
}
