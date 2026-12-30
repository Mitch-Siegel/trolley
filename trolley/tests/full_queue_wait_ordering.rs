use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};

use tokio::task;

use trolley::{
    NotificationHandler, Router, Service, Spawnable, events,
    router::{
        CallError, Handle, RouterCtx,
        handle::{NotifyError, TryNotifyError},
    },
};

#[derive(Router)]
struct Gate {
    n_calls: Arc<AtomicUsize>,
    n_notifs: Arc<AtomicUsize>,
}

struct GateParams {
    n_calls: Arc<AtomicUsize>,
    n_notifs: Arc<AtomicUsize>,
}

impl Spawnable for Gate {
    type Params = GateParams;
    type ShutdownResult = ();
    type Event = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(params: Self::Params, _ctx: RouterCtx<Self>) -> Self {
        Self {
            n_calls: params.n_calls,
            n_notifs: params.n_notifs,
        }
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

struct Tick;

impl Service<Tick> for Gate {
    type Output = ();

    async fn call(&self, _input: Tick) -> Self::Output {
        self.n_calls.fetch_add(1, Ordering::Relaxed);
    }
}

impl NotificationHandler for Gate {
    type Notif = u32;

    fn handle_notification(&mut self, _notif: Self::Notif) {
        self.n_notifs.fetch_add(1, Ordering::Relaxed);
    }
}

async fn spawn(
    call_depth: usize,
    notif_depth: usize,
) -> (
    Handle<Gate>,
    events::Receiver<()>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let n_calls = Arc::new(AtomicUsize::new(0));
    let n_notifs = Arc::new(AtomicUsize::new(0));

    let (handle, events) = Gate::spawn_from_params(
        GateParams {
            n_calls: n_calls.clone(),
            n_notifs: n_notifs.clone(),
        },
        1,
        1,
        call_depth,
        notif_depth,
        None,
    )
    .await;

    (handle, events, n_calls, n_notifs)
}

async fn settle() {
    for _ in 0..10 {
        task::yield_now().await;
    }
}

fn poll_now<F: Future>(fut: &mut Pin<Box<F>>) -> Poll<F::Output> {
    let mut ctx = Context::from_waker(Waker::noop());
    fut.as_mut().poll(&mut ctx)
}

fn pin_call(handle: &Handle<Gate>) -> Pin<Box<impl Future<Output = Result<(), CallError>>>> {
    Box::pin(handle.call(Tick, None, None, None))
}

fn pin_notify(
    handle: &Handle<Gate>,
    notif: u32,
) -> Pin<Box<impl Future<Output = Result<(), NotifyError<u32>>>>> {
    Box::pin(handle.notify(notif))
}

fn assert_pending<Output>(f: &mut Pin<Box<impl Future<Output = Output>>>) {
    assert!(poll_now(f).is_pending());
}

fn assert_ready_ok<E>(f: &mut Pin<Box<impl Future<Output = Result<(), E>>>>) {
    let Poll::Ready(result) = poll_now(f) else {
        panic!("future not ready");
    };

    assert!(result.is_ok());
}

fn assert_load(atomic_usize: &AtomicUsize, expected: usize) {
    assert_eq!(atomic_usize.load(Ordering::Relaxed), expected);
}

async fn assert_call_capacity(handle: &Handle<Gate>, n_calls: &AtomicUsize, depth: usize) {
    let before = n_calls.load(Ordering::Relaxed);

    let mut capacity_checkers: Vec<_> = (0..=depth).map(|_| pin_call(handle)).collect();

    for checker in &mut capacity_checkers {
        assert!(poll_now(checker).is_pending());
    }

    settle().await;

    assert_eq!(
        n_calls.load(Ordering::Relaxed) - before,
        depth,
        "call queue capacity changed"
    );
}

#[tokio::test]
async fn try_notif_on_full_queue() {
    let (handle, _events, _n_calls, n_notifs) = spawn(1, 1).await;

    handle.try_notify(1).unwrap();
    assert_eq!(handle.try_notify(2), Err(TryNotifyError::Full(2)));

    settle().await;
    assert_load(&n_notifs, 1);

    handle.try_notify(3).unwrap();
    settle().await;
    assert_load(&n_notifs, 2);

    handle.shutdown().await;
}

#[tokio::test]
async fn waiting_call_gets_free_place() {
    let (handle, _events, n_calls, _n_notifs) = spawn(1, 1).await;

    let mut filler = pin_call(&handle);
    assert_pending(&mut filler);

    let mut waiter = pin_call(&handle);
    assert_pending(&mut waiter);

    // router dequeues and spawns filler, leaving a place for waiter
    settle().await;
    assert_load(&n_calls, 1);

    // waiter gets accepted on this poll, runs after settle
    assert_pending(&mut waiter);
    settle().await;
    assert_ready_ok(&mut waiter);
    assert_load(&n_calls, 2);

    assert_ready_ok(&mut filler);
    drop(filler);
    drop(waiter);
    handle.shutdown().await;
}

#[tokio::test]
async fn waiting_notif_gets_free_place() {
    let (handle, _events, _n_calls, n_notifs) = spawn(1, 1).await;

    handle.try_notify(1).unwrap();

    let mut waiter = pin_notify(&handle, 2);
    assert_pending(&mut waiter);

    settle().await;
    assert_load(&n_notifs, 1);

    assert_ready_ok(&mut waiter);
    drop(waiter);

    settle().await;
    assert_load(&n_notifs, 2);

    handle.shutdown().await;
}

#[tokio::test]
async fn multiple_waiting_calls() {
    let (handle, _events, n_calls, _n_notifs) = spawn(1, 1).await;

    let mut filler = pin_call(&handle);
    assert_pending(&mut filler);

    let mut waiters: Vec<_> = (0..3).map(|_| pin_call(&handle)).collect();
    for waiter in &mut waiters {
        assert!(poll_now(waiter).is_pending());
    }

    let mut done = [false; 3];
    for _ in 0..10 {
        settle().await;
        for (waiter, finished) in waiters.iter_mut().zip(done.iter_mut()) {
            if !*finished && let Poll::Ready(result) = poll_now(waiter) {
                assert!(result.is_ok());
                *finished = true;
            }
        }

        if done.iter().all(|d| *d) {
            break;
        }
    }

    assert!(done.iter().all(|d| *d), "a waiting call never got in");
    assert_load(&n_calls, 4);

    assert_ready_ok(&mut filler);
    drop(filler);
    drop(waiters);

    handle.shutdown().await;
}

#[tokio::test]
async fn waiter_dropped_before_getting_in() {
    let (handle, _events, n_calls, _n_notifs) = spawn(1, 1).await;

    let mut filler = pin_call(&handle);
    assert_pending(&mut filler);

    let mut drop_me = pin_call(&handle);
    assert_pending(&mut drop_me);

    let mut next = pin_call(&handle);
    assert_pending(&mut next);

    drop(drop_me);

    settle().await;
    assert_load(&n_calls, 1);

    assert_pending(&mut next);
    settle().await;
    assert_ready_ok(&mut next);
    assert_load(&n_calls, 2);

    assert_ready_ok(&mut filler);
    drop(filler);
    drop(next);

    assert_call_capacity(&handle, &n_calls, 1).await;

    handle.shutdown().await;
}

#[tokio::test]
async fn waiter_dropped_after_getting_in() {
    let (handle, _events, n_calls, _n_notifs) = spawn(1, 1).await;

    let mut filler = pin_call(&handle);
    assert_pending(&mut filler);

    let mut first = pin_call(&handle);
    assert_pending(&mut first);

    let mut second = pin_call(&handle);
    assert_pending(&mut second);

    // filler goes, then its place is given to either first or second
    settle().await;
    assert_load(&n_calls, 1);

    // no matter if first or second got the place, we still have to end up with second getting it in the end (after this drop)
    drop(first);

    assert_pending(&mut second);
    settle().await;
    assert_ready_ok(&mut second);
    assert_load(&n_calls, 2);

    assert_ready_ok(&mut filler);
    drop(filler);
    drop(second);

    assert_call_capacity(&handle, &n_calls, 1).await;

    handle.shutdown().await;
}

#[tokio::test]
async fn full_call_queue_doesnt_block_notify() {
    let (handle, _events, _calls_run, n_notifs) = spawn(1, 1).await;

    let mut filler = pin_call(&handle);
    assert_pending(&mut filler);

    handle.try_notify(1).unwrap();
    settle().await;
    assert_load(&n_notifs, 1);

    assert_ready_ok(&mut filler);
    drop(filler);

    handle.shutdown().await;
}

#[tokio::test]
async fn full_notif_queue_doesnt_block_call() {
    let (handle, _events, n_calls, _n_notifs) = spawn(1, 1).await;

    handle.try_notify(1).unwrap();

    let mut call = pin_call(&handle);
    assert_pending(&mut call);

    settle().await;
    assert_load(&n_calls, 1);

    assert_ready_ok(&mut call);
    drop(call);
    handle.shutdown().await;
}
