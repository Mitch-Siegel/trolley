use std::{
    future,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{sync::Barrier, task, time};

use super::{
    AsymQueue, InFlight, NotifyingRwLock, Prio, QueuedAction, SharedActionQueue,
    handle_queue_wakeup,
};

use crate::{
    Service, ServiceMut,
    router::{NotificationHandler, RouterCtx, Spawnable},
};

type Log = Arc<Mutex<Vec<&'static str>>>;

struct Recorder {
    log: Log,
    barrier: Arc<Barrier>,
}

struct Read(&'static str);
struct Write(&'static str);

struct WaitOnBarrier;

impl Spawnable for Recorder {
    type Params = ();
    type ShutdownResult = ();
    type Event = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_params: Self::Params, _ctx: RouterCtx<Self>) -> Self {
        unreachable!()
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

impl Service<Read> for Recorder {
    type Output = ();

    fn call(&self, input: Read) -> impl Future<Output = Self::Output> + Send {
        self.log.lock().unwrap().push(input.0);
        future::ready(())
    }
}

impl ServiceMut<Write> for Recorder {
    type Output = ();

    fn call(&mut self, input: Write) -> impl Future<Output = Self::Output> + Send {
        self.log.lock().unwrap().push(input.0);
        future::ready(())
    }
}

impl Service<WaitOnBarrier> for Recorder {
    type Output = ();

    fn call(&self, _input: WaitOnBarrier) -> impl Future<Output = Self::Output> + Send {
        let barrier = self.barrier.clone();
        async move {
            barrier.wait().await;
        }
    }
}

impl NotificationHandler for Recorder {
    type Notif = &'static str;

    fn handle_notification(&mut self, notif: Self::Notif) {
        self.log.lock().unwrap().push(notif);
    }
}

fn setup(
    max_readers: u32,
    barrier_size: usize,
) -> (
    SharedActionQueue<Recorder>,
    NotifyingRwLock<Recorder>,
    Log,
    Arc<Barrier>,
    InFlight,
) {
    let log = Log::new(Mutex::new(Vec::new()));
    let barrier = Arc::new(Barrier::new(barrier_size));
    let state = Recorder {
        log: log.clone(),
        barrier: barrier.clone(),
    };

    let q = Arc::new(AsymQueue::new(8, 8, None));
    let lock = NotifyingRwLock::with_max_readers(state, max_readers);
    let in_flight = InFlight::new();

    (q, lock, log, barrier, in_flight)
}

fn push_read(q: &SharedActionQueue<Recorder>, name: &'static str) {
    let (action, _rsp) = QueuedAction::new_call(Read(name), None, None, None);
    let maybe_push_guard = q.try_reserve(Prio::Normal);
    maybe_push_guard.unwrap().push(action);
}

fn push_write(q: &SharedActionQueue<Recorder>, name: &'static str) {
    let (action, _rsp) = QueuedAction::new_call_mut(Write(name), None, None, None);
    let maybe_push_guard = q.try_reserve(Prio::Normal);
    maybe_push_guard.unwrap().push(action);
}

fn push_notif(q: &SharedActionQueue<Recorder>, name: &'static str) {
    let action = QueuedAction::new_notif(name, None, None, None);
    let maybe_push_guard = q.try_reserve(Prio::Preempt);
    maybe_push_guard.unwrap().push(action);
}

async fn settle() {
    for _ in 0..10 {
        task::yield_now().await;
    }
}

async fn step(
    q: &SharedActionQueue<Recorder>,
    lock: &NotifyingRwLock<Recorder>,
    in_flight: &InFlight,
) {
    handle_queue_wakeup(q, lock, in_flight);
    settle().await;
}

fn log_of(log: &Log) -> Vec<&'static str> {
    log.lock().unwrap().clone()
}

#[tokio::test]
async fn one_wakeup_drains_all_startable() {
    let (q, lock, log, _barrier, in_flight) = setup(3, 1);

    push_read(&q, "a");
    push_read(&q, "b");
    push_read(&q, "c");

    step(&q, &lock, &in_flight).await;
    assert_eq!(log_of(&log), ["a", "b", "c"]);
}

#[tokio::test]
async fn priority_runs_first_budged_command_keeps_place() {
    let (q, lock, log, _barrier, in_flight) = setup(3, 1);

    let held = lock.try_read_owned().unwrap();

    push_write(&q, "A");
    push_write(&q, "B");
    step(&q, &lock, &in_flight).await;

    assert_eq!(log_of(&log), Vec::<&'static str>::new());

    push_notif(&q, "N");
    step(&q, &lock, &in_flight).await;
    assert_eq!(log_of(&log), Vec::<&'static str>::new());

    drop(held);
    for _ in 0..3 {
        step(&q, &lock, &in_flight).await;
    }

    assert_eq!(log_of(&log), ["N", "A", "B"]);
}

#[tokio::test]
async fn shared_commands_run_together() {
    let (q, lock, _log, barrier, in_flight) = setup(2, 3);

    for _ in 0..2 {
        let (action, _rsp) = QueuedAction::new_call(WaitOnBarrier, None, None, None);
        let maybe_push_guard = q.try_reserve(Prio::Normal);
        maybe_push_guard.unwrap().push(action);
    }

    handle_queue_wakeup(&q, &lock, &in_flight);

    time::timeout(Duration::from_secs(1), barrier.wait())
        .await
        .expect("both calls should be running at once");
}
