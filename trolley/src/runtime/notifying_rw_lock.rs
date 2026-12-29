use std::{fmt, ops, sync::Arc};

use tokio::sync::{Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, TryLockError};

pub(in crate::runtime) struct NotifyingRwLock<T: Send + Sync> {
    lock: Arc<RwLock<T>>,
    on_guard_drop: Arc<Notify>,
}

#[allow(unused)]
impl<T: Send + Sync> NotifyingRwLock<T> {
    pub(in crate::runtime) fn new(value: T) -> Self {
        Self {
            lock: Arc::new(RwLock::new(value)),
            on_guard_drop: Arc::new(Notify::new()),
        }
    }

    pub(in crate::runtime) async fn wait_for_guard_drop(&self) {
        self.on_guard_drop.notified().await;
    }

    pub(in crate::runtime) fn with_max_readers(value: T, max_reads: u32) -> Self {
        Self {
            lock: Arc::new(RwLock::with_max_readers(value, max_reads)),
            on_guard_drop: Arc::new(Notify::new()),
        }
    }

    pub(in crate::runtime) async fn read_owned(&self) -> NotifyingRwLockReadGuard<T> {
        let guard = self.lock.clone().read_owned().await;

        NotifyingRwLockReadGuard {
            guard,
            _on_drop: self.on_guard_drop.clone().into(),
        }
    }

    pub(in crate::runtime) async fn write_owned(&self) -> NotifyingRwLockWriteGuard<T> {
        let guard = self.lock.clone().write_owned().await;

        NotifyingRwLockWriteGuard {
            guard,
            _on_drop: self.on_guard_drop.clone().into(),
        }
    }

    pub(in crate::runtime) fn try_read_owned(
        &self,
    ) -> Result<NotifyingRwLockReadGuard<T>, TryLockError> {
        let guard = self.lock.clone().try_read_owned()?;

        Ok(NotifyingRwLockReadGuard {
            guard,
            _on_drop: self.on_guard_drop.clone().into(),
        })
    }

    pub(in crate::runtime) fn try_write_owned(
        &self,
    ) -> Result<NotifyingRwLockWriteGuard<T>, TryLockError> {
        let guard = self.lock.clone().try_write_owned()?;

        Ok(NotifyingRwLockWriteGuard {
            guard,
            _on_drop: self.on_guard_drop.clone().into(),
        })
    }

    pub(in crate::runtime) fn into_inner(self) -> T {
        Arc::into_inner(self.lock).unwrap().into_inner()
    }
}

// just make sure this is dropped last, after the internal guard is actually released
struct NotifyOnDrop(Arc<Notify>);

impl From<Arc<Notify>> for NotifyOnDrop {
    fn from(value: Arc<Notify>) -> Self {
        Self(value)
    }
}

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

pub(in crate::runtime) struct NotifyingRwLockReadGuard<T> {
    guard: OwnedRwLockReadGuard<T>,
    _on_drop: NotifyOnDrop,
}

impl<T> ops::Deref for NotifyingRwLockReadGuard<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.guard.deref()
    }
}

impl<T> fmt::Debug for NotifyingRwLockReadGuard<T>
where
    T: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T> fmt::Display for NotifyingRwLockReadGuard<T>
where
    T: fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}
pub(in crate::runtime) struct NotifyingRwLockWriteGuard<T> {
    guard: OwnedRwLockWriteGuard<T>,
    _on_drop: NotifyOnDrop,
}

impl<T> ops::Deref for NotifyingRwLockWriteGuard<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.guard.deref()
    }
}

impl<T> ops::DerefMut for NotifyingRwLockWriteGuard<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.guard.deref_mut()
    }
}

impl<T> fmt::Debug for NotifyingRwLockWriteGuard<T>
where
    T: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T> fmt::Display for NotifyingRwLockWriteGuard<T>
where
    T: fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    use std::{
        pin,
        sync::Mutex,
        task::{Context, Poll, Wake, Waker},
    };

    use tokio::time::{Duration, timeout};

    #[test]
    fn reader_limit() {
        let l = NotifyingRwLock::with_max_readers((), 2);

        let r1 = l.try_read_owned().unwrap();
        let r2 = l.try_read_owned().unwrap();

        assert!(l.try_read_owned().is_err());
        assert!(l.try_write_owned().is_err());

        drop(r1);
        assert!(l.try_write_owned().is_err());

        drop(r2);

        l.try_write_owned().unwrap();
    }

    #[tokio::test]
    async fn dropped_guard_wakes_waiter() {
        let l = NotifyingRwLock::with_max_readers((), 1);

        let r1 = l.try_read_owned().unwrap();

        assert!(
            timeout(Duration::from_millis(10), l.wait_for_guard_drop())
                .await
                .is_err()
        );

        drop(r1);

        assert!(
            timeout(Duration::from_millis(10), l.wait_for_guard_drop())
                .await
                .is_ok()
        );
    }

    struct LockProbe {
        lock: Arc<NotifyingRwLock<()>>,
        was_free: Mutex<Vec<bool>>,
    }

    impl Wake for LockProbe {
        fn wake(self: Arc<Self>) {
            let free = self.lock.try_write_owned().is_ok();
            self.was_free.lock().unwrap().push(free);
        }
    }

    #[tokio::test]
    async fn read_releases_before_waking() {
        let l = Arc::new(NotifyingRwLock::with_max_readers((), 1));

        let probe = Arc::new(LockProbe {
            lock: l.clone(),
            was_free: Mutex::new(Vec::new()),
        });
        let waker = Waker::from(probe.clone());

        let r1 = l.try_read_owned().unwrap();

        let mut wait = pin::pin!(l.wait_for_guard_drop());
        assert_eq!(
            wait.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        );

        drop(r1);

        // we should have been woken exactly one time, when the lock was already released
        assert_eq!(*probe.was_free.lock().unwrap(), vec!(true));
    }

    #[tokio::test]
    async fn write_releases_before_waking() {
        let l = Arc::new(NotifyingRwLock::with_max_readers((), 1));

        let probe = Arc::new(LockProbe {
            lock: l.clone(),
            was_free: Mutex::new(Vec::new()),
        });
        let waker = Waker::from(probe.clone());

        let w1 = l.try_write_owned().unwrap();

        let mut wait = pin::pin!(l.wait_for_guard_drop());
        assert_eq!(
            wait.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        );

        drop(w1);

        // we should have been woken exactly one time, when the lock was already released
        assert_eq!(*probe.was_free.lock().unwrap(), vec!(true));
    }
}
