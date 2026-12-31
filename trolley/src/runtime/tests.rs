use std::{
    future,
    sync::{Arc, Mutex, mpsc as sync_mpsc},
    task::{Context, Waker},
    time::Duration,
};

use tokio::{
    sync::{Barrier, oneshot},
    task,
    time::{self, timeout},
};

use super::{
    AsymQueue, InFlight, NotifyingRwLock, Prio, QueuedAction, SharedActionQueue,
    handle_queue_wakeup,
};

use crate::{
    InternalEventHandler, Router, Service, ServiceMut,
    events::Receiver,
    router::{Handle, NotificationHandler, RouterCtx, Spawnable},
};

type Log = Arc<Mutex<Vec<&'static str>>>;

struct Recorder {
    log: Log,
    barrier: Arc<Barrier>,
    ctx: Option<RouterCtx<Self>>,
}

struct RecorderParams {
    log: Log,
    barrier: Arc<Barrier>,
}

struct Read(&'static str);
struct Write(&'static str);

struct WaitOnBarrier {
    before: &'static str,
    after: &'static str,
}

struct WaitOnBarrierMut {
    before: &'static str,
    after: &'static str,
}

struct MakeInternalEvent {
    before: &'static str,
    event: InternalEvent,
    after: &'static str,
}

struct MakeInternalEventThenWait {
    before: &'static str,
    event: InternalEvent,
    after: &'static str,
}

impl Spawnable for Recorder {
    type Params = RecorderParams;
    type ShutdownResult = Log;
    type Event = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(params: Self::Params, ctx: RouterCtx<Self>) -> Self {
        Self {
            log: params.log,
            barrier: params.barrier,
            ctx: Some(ctx),
        }
    }

    #[expect(clippy::unused_async_trait_impl)]
    async fn shutdown(self) -> Self::ShutdownResult {
        self.log
    }
}

impl Router for Recorder {}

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

    fn call(&self, input: WaitOnBarrier) -> impl Future<Output = Self::Output> + Send {
        let barrier = self.barrier.clone();
        async move {
            self.log.lock().unwrap().push(input.before);
            barrier.wait().await;
            self.log.lock().unwrap().push(input.after);
        }
    }
}

impl ServiceMut<WaitOnBarrierMut> for Recorder {
    type Output = ();

    fn call(&mut self, input: WaitOnBarrierMut) -> impl Future<Output = Self::Output> + Send {
        let barrier = self.barrier.clone();
        async move {
            self.log.lock().unwrap().push(input.before);
            barrier.wait().await;
            self.log.lock().unwrap().push(input.after);
        }
    }
}

impl Service<MakeInternalEvent> for Recorder {
    type Output = ();

    async fn call(&self, input: MakeInternalEvent) {
        self.log.lock().unwrap().push(input.before);
        self.ctx
            .as_ref()
            .unwrap()
            .send_internal_event(input.event)
            .unwrap();
        self.log.lock().unwrap().push(input.after);
    }
}

impl Service<MakeInternalEventThenWait> for Recorder {
    type Output = ();

    fn call(&self, input: MakeInternalEventThenWait) -> impl Future<Output = Self::Output> + Send {
        let barrier = self.barrier.clone();
        async move {
            self.log.lock().unwrap().push(input.before);
            self.ctx
                .as_ref()
                .unwrap()
                .send_internal_event(input.event)
                .unwrap();
            barrier.wait().await;
            self.log.lock().unwrap().push(input.after);
        }
    }
}

impl NotificationHandler for Recorder {
    type Notif = &'static str;

    fn handle_notification(&mut self, notif: Self::Notif) {
        self.log.lock().unwrap().push(notif);
    }
}

enum InternalEvent {
    Log(&'static str),
    LogBlockLog {
        before_block: &'static str,
        started: oneshot::Sender<()>,
        unblock_rx: sync_mpsc::Receiver<()>,
        after_block: &'static str,
    },
}

impl InternalEventHandler for Recorder {
    type InternalEvent = InternalEvent;

    fn handle_internal_event(&self, internal_event: Self::InternalEvent) {
        match internal_event {
            InternalEvent::Log(msg) => {
                self.log.lock().unwrap().push(msg);
            }
            InternalEvent::LogBlockLog {
                before_block,
                started,
                unblock_rx: barrier,
                after_block,
            } => {
                self.log.lock().unwrap().push(before_block);
                started.send(()).unwrap();
                barrier.recv().unwrap();
                self.log.lock().unwrap().push(after_block);
            }
        }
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
        ctx: None,
    };

    let q = Arc::new(AsymQueue::new(8, 8, None));
    let lock = NotifyingRwLock::with_max_readers(state, max_readers);
    let in_flight = InFlight::new();

    (q, lock, log, barrier, in_flight)
}

async fn spawn_setup(
    max_readers: u32,
    barrier_size: usize,
) -> (
    Handle<Recorder>,
    Receiver<<Recorder as Spawnable>::Event>,
    Arc<Barrier>,
) {
    let log = Log::new(Mutex::new(Vec::new()));
    let barrier = Arc::new(Barrier::new(barrier_size));

    let params = RecorderParams {
        log,
        barrier: barrier.clone(),
    };

    let (handle, events) = Recorder::spawn_from_params(params, max_readers, 5, 5, 5, Some(5)).await;

    (handle, events, barrier)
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

/*
 * Tests of non-runtime-main-loop components
 */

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
async fn priority_runs_first_budged_mut_command_keeps_place() {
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
    let (q, lock, log, barrier, in_flight) = setup(2, 3);

    let call_names = ["0", "1"];

    for name in call_names {
        let (action, _rsp) = QueuedAction::new_call(
            WaitOnBarrier {
                before: name,
                after: name,
            },
            None,
            None,
            None,
        );
        let maybe_push_guard = q.try_reserve(Prio::Normal);
        maybe_push_guard.unwrap().push(action);
    }

    handle_queue_wakeup(&q, &lock, &in_flight);

    time::timeout(Duration::from_secs(1), barrier.wait())
        .await
        .expect("both calls should be running at once");

    // don't care about ordering here
    let log = log_of(&log);
    assert_eq!(log.iter().filter(|e| **e == "0").count(), 2);
    assert_eq!(log.iter().filter(|e| **e == "1").count(), 2);
}

/*
 * Tests of runtime main loop itself, including dispatch of commands
 */

#[tokio::test]
async fn mut_fences_const() {
    let (recorder, _events, barrier) = spawn_setup(3, 2).await;

    let mut little_a = Box::pin(recorder.call(
        WaitOnBarrier {
            before: "start wait on barrier a",
            after: "end wait on barrier a",
        },
        None,
        None,
        None,
    ));
    let mut big_a = Box::pin(recorder.call_mut(Write("A"), None, None, None));
    let mut little_b = Box::pin(recorder.call(
        WaitOnBarrier {
            before: "start wait on barrier b",
            after: "end wait on barrier b",
        },
        None,
        None,
        None,
    ));

    let mut ctx = Context::from_waker(Waker::noop());
    assert!(little_a.as_mut().poll(&mut ctx).is_pending());
    assert!(big_a.as_mut().poll(&mut ctx).is_pending());
    assert!(little_b.as_mut().poll(&mut ctx).is_pending());

    settle().await;
    assert!(little_a.as_mut().poll(&mut ctx).is_pending());
    assert!(big_a.as_mut().poll(&mut ctx).is_pending());
    assert!(little_b.as_mut().poll(&mut ctx).is_pending());

    timeout(Duration::from_millis(10), barrier.wait())
        .await
        .unwrap();
    settle().await;
    assert!(little_a.as_mut().poll(&mut ctx).is_ready());
    assert!(big_a.as_mut().poll(&mut ctx).is_ready());
    assert!(little_b.as_mut().poll(&mut ctx).is_pending());

    timeout(Duration::from_millis(10), barrier.wait())
        .await
        .unwrap();
    settle().await;
    assert!(little_b.as_mut().poll(&mut ctx).is_ready());

    drop(little_a);
    drop(big_a);
    drop(little_b);

    let log = timeout(Duration::from_millis(10), recorder.shutdown())
        .await
        .expect("router shutdown hung");

    assert_eq!(
        log_of(&log),
        [
            "start wait on barrier a",
            "end wait on barrier a",
            "A",
            "start wait on barrier b",
            "end wait on barrier b"
        ]
    );
}

#[tokio::test]
async fn internal_event_beside_const_call_fencing_mut() {
    let (recorder, _events, barrier) = spawn_setup(3, 2).await;

    let mut send_e = Box::pin(recorder.call(
        MakeInternalEventThenWait {
            before: "start make internal event then wait",
            event: InternalEvent::Log("e"),
            after: "end make internal event then wait",
        },
        None,
        None,
        None,
    ));

    let mut mut_c = Box::pin(recorder.call_mut(Write("C"), None, None, None));

    let mut ctx = Context::from_waker(Waker::noop());
    assert!(send_e.as_mut().poll(&mut ctx).is_pending());
    assert!(mut_c.as_mut().poll(&mut ctx).is_pending());

    settle().await;
    assert!(send_e.as_mut().poll(&mut ctx).is_pending());
    assert!(mut_c.as_mut().poll(&mut ctx).is_pending());

    timeout(Duration::from_millis(10), barrier.wait())
        .await
        .unwrap();
    settle().await;
    assert!(mut_c.as_mut().poll(&mut ctx).is_ready());

    drop(send_e);
    drop(mut_c);

    let log = timeout(Duration::from_millis(10), recorder.shutdown())
        .await
        .expect("router shutdown hung");

    let log = log_of(&log);

    let before_send_idx = log
        .iter()
        .position(|msg| msg == &"start make internal event then wait")
        .unwrap();
    let after_send_idx = log
        .iter()
        .position(|msg| msg == &"end make internal event then wait")
        .unwrap();
    let e_idx = log.iter().position(|msg| msg == &"e").unwrap();
    let c_idx = log.iter().position(|msg| msg == &"C").unwrap();

    assert!(e_idx > before_send_idx); // sanity check
    assert!(after_send_idx > e_idx); // e ran while send_e held state too

    assert_eq!(c_idx, log.len() - 1);
}

#[tokio::test]
async fn notif_preempts_queued_calls() {
    let (recorder, _events, barrier) = spawn_setup(2, 2).await;

    let mut long_call = Box::pin(recorder.call_mut(
        WaitOnBarrierMut {
            before: "start waiting on barrier",
            after: "done waiting on barrier",
        },
        None,
        None,
        None,
    ));

    let mut ctx = Context::from_waker(Waker::noop());
    assert!(long_call.as_mut().poll(&mut ctx).is_pending());

    let mut little_a = Box::pin(recorder.call(Read("a"), None, None, None));
    let mut little_b = Box::pin(recorder.call(Read("b"), None, None, None));

    assert!(little_a.as_mut().poll(&mut ctx).is_pending());
    assert!(little_b.as_mut().poll(&mut ctx).is_pending());

    recorder.notify("N").await.unwrap();
    settle().await;

    timeout(Duration::from_millis(10), barrier.wait())
        .await
        .unwrap();
    settle().await;

    assert!(long_call.as_mut().poll(&mut ctx).is_ready());
    assert!(little_a.as_mut().poll(&mut ctx).is_ready());
    assert!(little_b.as_mut().poll(&mut ctx).is_ready());

    drop(long_call);
    drop(little_a);
    drop(little_b);

    settle().await;

    let log = timeout(Duration::from_millis(10), recorder.shutdown())
        .await
        .expect("router shutdown hung");

    let log = log_of(&log);

    let little_a_idx = log.iter().position(|msg| msg == &"a").unwrap();
    let little_b_idx = log.iter().position(|msg| msg == &"b").unwrap();

    let n_idx = log.iter().position(|msg| msg == &"N").unwrap();

    assert!(n_idx < little_a_idx);
    assert!(n_idx < little_b_idx);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_internal_event_handler() {
    let (recorder, _events, _barrier) = spawn_setup(2, 2).await;

    let (started_tx, started_rx) = oneshot::channel();
    let (sync_unblock_tx, sync_unblock_rx) = sync_mpsc::channel();

    timeout(
        Duration::from_millis(10),
        recorder.call(
            MakeInternalEvent {
                before: "start make internal event",
                event: InternalEvent::LogBlockLog {
                    before_block: "start blocking internal event handler",
                    started: started_tx,
                    unblock_rx: sync_unblock_rx,
                    after_block: "end blocking internal event handler",
                },
                after: "end make internal event",
            },
            None,
            None,
            None,
        ),
    )
    .await
    .expect("hung on call MakeInternalEvent")
    .expect("failed to call MakeInternalEvent");

    timeout(Duration::from_millis(100), started_rx)
        .await
        .expect("hung waitng for blocking internal event start")
        .unwrap();

    let mut big_c = Box::pin(recorder.call_mut(Write("C"), None, None, None));

    let mut ctx = Context::from_waker(Waker::noop());
    assert!(big_c.as_mut().poll(&mut ctx).is_pending());

    sync_unblock_tx.send(()).unwrap();

    timeout(Duration::from_millis(100), big_c)
        .await
        .expect("mut call hung")
        .expect("mut call failed");

    let log = timeout(Duration::from_millis(100), recorder.shutdown())
        .await
        .expect("router shutdown hung");

    let log = log_of(&log);

    let make_start = log
        .iter()
        .position(|msg| *msg == "start make internal event")
        .unwrap();
    let make_end = log
        .iter()
        .position(|msg| *msg == "end make internal event")
        .unwrap();
    let hdlr_start = log
        .iter()
        .position(|msg| *msg == "start blocking internal event handler")
        .unwrap();
    let hdlr_end = log
        .iter()
        .position(|msg| *msg == "end blocking internal event handler")
        .unwrap();

    assert!(make_end > make_start);
    assert!(hdlr_start > make_start);
    assert!(hdlr_end > hdlr_start);

    assert_eq!(log[log.len() - 1..], ["C"]);
}
