use std::{any::Any, pin::Pin};

use tokio::time::{self, Instant};

use crate::{
    router::{CallError, error::Timeout},
    runtime::{
        NotifyingRwLock,
        notifying_rw_lock::{NotifyingRwLockReadGuard, NotifyingRwLockWriteGuard},
    },
};

mod calls;
mod internal_event;
mod notif;

pub(crate) use calls::{ServiceCall, ServiceCallMut};
pub(crate) use internal_event::InternalEvent;
pub(crate) use notif::Notification;

pub(super) enum QueuedRunnable<State> {
    Const(Box<dyn ConstRunnable<State>>),
    Mut(Box<dyn MutRunnable<State>>),
}

pub(super) enum ReadyRunnable<State> {
    Const(
        NotifyingRwLockReadGuard<State>,
        Box<dyn ConstRunnable<State>>,
    ),
    Mut(
        NotifyingRwLockWriteGuard<State>,
        Box<dyn MutRunnable<State>>,
    ),
}

impl<State> ReadyRunnable<State>
where
    State: Send + Sync + 'static,
{
    pub(super) fn run(
        self,
        maybe_exec_deadline: Option<Instant>,
    ) -> Pin<Box<impl Future<Output = ()> + Send>> {
        Box::pin(async move {
            let run_future = match self {
                Self::Const(state, c) => c.run(state),
                Self::Mut(state, m) => m.run(state),
            };

            if let Some(exec_deadline) = maybe_exec_deadline {
                // runtime can't do anything about timeout here, up to `Drop` implementation of `ConstCall`/`MutCall` implementor
                let _ = time::timeout_at(exec_deadline, run_future).await;
            } else {
                let () = run_future.await;
            }
        })
    }
}

impl<State> QueuedRunnable<State>
where
    State: Send + Sync + 'static,
{
    pub(super) fn try_acquire_state(
        self,
        state_handle: &NotifyingRwLock<State>,
        maybe_deadline: Option<Instant>,
    ) -> Result<Option<ReadyRunnable<State>>, Self> {
        match self {
            Self::Const(c) => {
                if let Some(state_deadline) = maybe_deadline {
                    let now = Instant::now();
                    if now > state_deadline {
                        tokio::spawn(c.on_error(CallError::Timeout(Timeout::AcquireState)));
                        return Ok(None);
                    }
                }

                if let Ok(state) = state_handle.try_read_owned() {
                    Ok(Some(ReadyRunnable::Const(state, c)))
                } else {
                    Err(Self::Const(c))
                }
            }
            Self::Mut(m) => {
                if let Some(state_deadline) = maybe_deadline {
                    let now = Instant::now();
                    if now > state_deadline {
                        tokio::spawn(m.on_error(CallError::Timeout(Timeout::AcquireState)));
                        return Ok(None);
                    }
                }

                if let Ok(state) = state_handle.try_write_owned() {
                    Ok(Some(ReadyRunnable::Mut(state, m)))
                } else {
                    Err(Self::Mut(m))
                }
            }
        }
    }

    pub(super) fn on_error(self, error: CallError) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        match self {
            Self::Const(qc) => qc.on_error(error),
            Self::Mut(qm) => qm.on_error(error),
        }
    }

    pub(super) fn take(self) -> Box<dyn Any> {
        match self {
            Self::Const(qc) => Box::new(qc),
            Self::Mut(qm) => Box::new(qm),
        }
    }
}

/// runnable action which requires read access to the backing state
pub(in crate::runtime) trait ConstRunnable<State>: Send + 'static {
    fn run(
        self: Box<Self>,
        state: NotifyingRwLockReadGuard<State>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    fn on_error(self: Box<Self>, error: CallError) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    fn span(&self) -> tracing::Span;
}

/// runnable action which requires write access to the backing state
pub(in crate::runtime) trait MutRunnable<State>: Send + 'static {
    fn run(
        self: Box<Self>,
        state: NotifyingRwLockWriteGuard<State>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    fn on_error(self: Box<Self>, error: CallError) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    fn span(&self) -> tracing::Span;
}

// async fn acquire_state_read<State>(
//     state_handle: &RwLock<State>,
//     timeout: Duration,
// ) -> Result<(RwLockReadGuard<'_, State>, Duration), Error> {
//     if let Ok((state, remaining)) = await_with_timeout(state_handle.read(), timeout).await {
//         Ok((state, remaining))
//     } else {
//         tracing::error!("timed out waiting for read lock on state handle");
//         Err(Error::RwLockTimeout(timeout))
//     }
// }

// async fn acquire_state_write<State>(
//     state_handle: &RwLock<State>,
//     duration: Duration,
// ) -> Result<(RwLockWriteGuard<'_, State>, Duration), Error> {
//     if let Ok((state, remaining)) = await_with_timeout(state_handle.write(), duration).await {
//         Ok((state, remaining))
//     } else {
//         tracing::error!("timed out waiting for write lock on state handle");
//         Err(Error::RwLockTimeout(duration))
//     }
// }

// async fn await_call_with_timeout<Output>(
//     f: impl Future<Output = Output>,
//     lock_time: Duration,
//     duration: Duration,
// ) -> Result<Output, Error> {
//     match await_with_timeout(f, duration).await {
//         Ok((output, _)) => Ok(output),
//         Err(_e) => {
//             let timeout_err = Error::ExecuteTimeout(lock_time, duration);
//             tracing::error!(%timeout_err);
//             Err(timeout_err)
//         }
//     }
// }

// /// Acquires state guard within the timeout, taking the future of the in-flight acquisition
// /// Returns `(guard, time spent acquiring the lock, time available to execute the call)`.
// async fn acquire_guard_within_timeout<Guard>(
//     acquire: impl Future<Output = Result<(Guard, Duration), Error>>,
//     timeout: Timeout,
// ) -> Result<(Guard, Duration, Duration), Error> {
//     let (guard, remaining) = acquire.await?;
//     let state_timeout = timeout.state_timeout();
//     let lock_time = state_timeout
//         .checked_sub(remaining)
//         .expect("lock time exceeded state timeout time");

//     let exec_timeout = match timeout {
//         Timeout::Single(_) => remaining,
//         Timeout::Explicit { exec_timeout, .. } => exec_timeout,
//     };

//     tracing::trace!(
//         "acquired state guard in {:?}, {:?} to execute call",
//         lock_time,
//         exec_timeout
//     );
//     Ok((guard, lock_time, exec_timeout))
// }
