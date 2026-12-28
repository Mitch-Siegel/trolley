use std::{
    cmp,
    sync::{Mutex, MutexGuard},
};

use tokio::sync::Notify;

mod priority_semaphore;

use priority_semaphore::{PrioritySemaphore, PrioritySemaphorePermit};

#[cfg(test)]
mod tests;

#[derive(PartialOrd, Ord, PartialEq, Eq)]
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

#[derive(Debug)]
pub(crate) enum PushError<T> {
    Closed(T),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TryPushError<T> {
    Closed(T),
    Full(T),
}

mod inner;

use inner::AsymQueueInner;

pub(crate) struct AsymQueue<T> {
    normal_cap: PrioritySemaphore<2>,
    preempt_cap: PrioritySemaphore<2>,
    on_push: Notify,
    inner: Mutex<AsymQueueInner<T>>,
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

    async fn push_inner(&self, prio: Prio, cap_prio: usize, item: T) -> Result<(), PushError<T>> {
        // before even trying to get a permit, make sure we're not closed
        {
            if self.inner.lock().unwrap().closed() {
                return Err(PushError::Closed(item));
            }
            // FUTURE: hold guard across an initial try_acquire to prevent double-locking?
        }
        let permit = match prio {
            Prio::Normal => self.normal_cap.acquire(cap_prio),
            Prio::Preempt => self.preempt_cap.acquire(cap_prio),
        }
        .await;

        // reacquire guard, hold for the rest of the function
        let mut inner = self.inner.lock().unwrap();
        // TODO: use result type here
        inner
            .push(prio, permit, item)
            .unwrap_or_else(|_| panic!("couldn't push"));
        self.on_push.notify_one();
        Ok(())
    }

    fn try_push_inner(&self, prio: Prio, cap_prio: usize, item: T) -> Result<(), TryPushError<T>> {
        let mut inner = self.inner.lock().unwrap();
        if inner.closed() {
            return Err(TryPushError::Closed(item));
        }

        let maybe_permit = match prio {
            Prio::Normal => self.normal_cap.try_acquire(cap_prio),
            Prio::Preempt => self.preempt_cap.try_acquire(cap_prio),
        };

        if let Some(permit) = maybe_permit {
            inner.push(prio, permit, item).map_err(|e| match e {
                PushError::Closed(action) => TryPushError::Closed(action),
            })?;

            self.on_push.notify_one();
            Ok(())
        } else {
            Err(TryPushError::Full(item))
        }
    }

    pub(crate) fn try_push(&self, prio: Prio, action: T) -> Result<(), TryPushError<T>> {
        self.try_push_inner(prio, 0, action)
    }

    pub(crate) fn try_push_with_overcap(&self, prio: Prio, item: T) -> Result<(), TryPushError<T>> {
        self.try_push_inner(prio, 1, item)
    }

    pub(crate) async fn push(&self, prio: Prio, item: T) -> Result<(), PushError<T>> {
        self.push_inner(prio, 0, item).await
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
