use std::{
    cmp,
    sync::{Mutex, MutexGuard},
};

use tokio::sync::Notify;

mod priority_semaphore;

use priority_semaphore::{PrioritySemaphore, PrioritySemaphorePermit};

#[cfg(test)]
mod tests;

#[derive(Copy, Clone, PartialOrd, Ord, PartialEq, Eq)]
pub(crate) enum Prio {
    Normal,
    Preempt,
}

struct AsymQueueItem<T> {
    prio: Prio,
    seq: u64,
    permit: PrioritySemaphorePermit<2>,
    item: T,
}

impl<State> PartialEq for AsymQueueItem<State> {
    fn eq(&self, other: &Self) -> bool {
        (self.prio == other.prio) && (self.seq == other.seq)
    }
}

impl<State> Eq for AsymQueueItem<State> {}

impl<State> cmp::PartialOrd for AsymQueueItem<State> {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<State> Ord for AsymQueueItem<State> {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        self.prio.cmp(&other.prio).then(other.seq.cmp(&self.seq))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReserveError {
    Closed,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TryReserveError {
    Closed,
    Full,
}

mod inner;

use inner::AsymQueueInner;

pub(crate) struct AsymQueue<T> {
    normal_cap: PrioritySemaphore<2>,
    preempt_cap: PrioritySemaphore<2>,
    on_push: Notify,
    inner: Mutex<AsymQueueInner<T>>,
}

pub(crate) struct PushGuard<'g, T> {
    guard: MutexGuard<'g, AsymQueueInner<T>>,
    on_push: &'g Notify,
    prio: Prio,
    permit: PrioritySemaphorePermit<2>,
}

impl<T> PushGuard<'_, T> {
    pub(crate) fn push(mut self, item: T) {
        self.guard
            .push(self.prio, self.permit, item)
            .unwrap_or_else(|_| unreachable!());
        self.on_push.notify_one();
    }
}

pub(super) struct PopGuard<'g, T> {
    guard: MutexGuard<'g, AsymQueueInner<T>>,
    prio: Prio,
    seq: u64,
    permit: PrioritySemaphorePermit<2>,
}

impl<T> PopGuard<'_, T> {
    // emplace an item using the same priority as what was popped
    pub(super) fn emplace(mut self, item: T) {
        self.guard
            .emplace(AsymQueueItem {
                prio: self.prio,
                seq: self.seq,
                permit: self.permit,
                item,
            })
            .unwrap_or_else(|_| unreachable!());
    }
}

impl<T> AsymQueue<T> {
    pub(crate) fn new(normal_cap: usize, preempt_cap: usize, overcap_limit: Option<usize>) -> Self {
        let overcap_limit = overcap_limit.unwrap_or(usize::MAX);

        Self {
            normal_cap: PrioritySemaphore::new([normal_cap, overcap_limit]),
            preempt_cap: PrioritySemaphore::new([preempt_cap, overcap_limit]),
            on_push: Notify::new(),
            inner: Mutex::new(AsymQueueInner::new()),
        }
    }

    async fn reserve_inner(
        &self,
        prio: Prio,
        cap_prio: usize,
    ) -> Result<PushGuard<'_, T>, ReserveError> {
        if self.inner.lock().unwrap().closed() {
            return Err(ReserveError::Closed);
        }

        let permit = match prio {
            Prio::Normal => self.normal_cap.acquire(cap_prio),
            Prio::Preempt => self.preempt_cap.acquire(cap_prio),
        }
        .await;

        let inner = self.inner.lock().unwrap();
        if inner.closed() {
            return Err(ReserveError::Closed);
        }

        Ok(PushGuard {
            guard: inner,
            on_push: &self.on_push,
            prio,
            permit,
        })
    }

    fn try_reserve_inner(
        &self,
        prio: Prio,
        cap_prio: usize,
    ) -> Result<PushGuard<'_, T>, TryReserveError> {
        let inner = self.inner.lock().unwrap();
        if inner.closed() {
            return Err(TryReserveError::Closed);
        }

        let permit = match prio {
            Prio::Normal => self.normal_cap.try_acquire(cap_prio),
            Prio::Preempt => self.preempt_cap.try_acquire(cap_prio),
        }
        .ok_or(TryReserveError::Full)?;

        Ok(PushGuard {
            guard: inner,
            on_push: &self.on_push,
            prio,
            permit,
        })
    }

    pub(crate) fn try_reserve(&self, prio: Prio) -> Result<PushGuard<'_, T>, TryReserveError> {
        self.try_reserve_inner(prio, 0)
    }

    pub(crate) fn try_reserve_with_overcap(
        &self,
        prio: Prio,
    ) -> Result<PushGuard<'_, T>, TryReserveError> {
        self.try_reserve_inner(prio, 1)
    }

    pub(crate) async fn reserve(&self, prio: Prio) -> Result<PushGuard<'_, T>, ReserveError> {
        self.reserve_inner(prio, 0).await
    }

    pub(super) fn try_pop(&self) -> Option<(PopGuard<'_, T>, T)> {
        let mut inner = self.inner.lock().unwrap();
        if inner.closed() {
            return None;
        }
        inner.pop().map(
            |AsymQueueItem {
                 prio,
                 seq,
                 permit,
                 item,
             }| {
                (
                    PopGuard {
                        permit,
                        guard: inner,
                        prio,
                        seq,
                    },
                    item,
                )
            },
        )
    }

    pub(crate) fn close(&self) -> Result<(), ()> {
        let mut inner = self.inner.lock().unwrap();
        if inner.closed() {
            Err(())
        } else {
            inner.close();
            Ok(())
        }
    }

    pub(crate) const fn on_push(&self) -> &Notify {
        &self.on_push
    }
}
