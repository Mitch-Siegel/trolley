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
            on_drop: self.on_guard_drop.clone(),
        }
    }

    pub(in crate::runtime) async fn write_owned(&self) -> NotifyingRwLockWriteGuard<T> {
        let guard = self.lock.clone().write_owned().await;

        NotifyingRwLockWriteGuard {
            guard,
            on_drop: self.on_guard_drop.clone(),
        }
    }

    pub(in crate::runtime) fn try_read_owned(
        &self,
    ) -> Result<NotifyingRwLockReadGuard<T>, TryLockError> {
        let guard = self.lock.clone().try_read_owned()?;

        Ok(NotifyingRwLockReadGuard {
            guard,
            on_drop: self.on_guard_drop.clone(),
        })
    }

    pub(in crate::runtime) fn try_write_owned(
        &self,
    ) -> Result<NotifyingRwLockWriteGuard<T>, TryLockError> {
        let guard = self.lock.clone().try_write_owned()?;

        Ok(NotifyingRwLockWriteGuard {
            guard,
            on_drop: self.on_guard_drop.clone(),
        })
    }

    pub(in crate::runtime) fn into_inner(self) -> T {
        Arc::into_inner(self.lock).unwrap().into_inner()
    }
}

pub(in crate::runtime) struct NotifyingRwLockReadGuard<T> {
    guard: OwnedRwLockReadGuard<T>,
    on_drop: Arc<Notify>,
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
impl<T> Drop for NotifyingRwLockReadGuard<T> {
    fn drop(&mut self) {
        self.on_drop.notify_one();
    }
}

pub(in crate::runtime) struct NotifyingRwLockWriteGuard<T> {
    guard: OwnedRwLockWriteGuard<T>,
    on_drop: Arc<Notify>,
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
impl<T> Drop for NotifyingRwLockWriteGuard<T> {
    fn drop(&mut self) {
        self.on_drop.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
