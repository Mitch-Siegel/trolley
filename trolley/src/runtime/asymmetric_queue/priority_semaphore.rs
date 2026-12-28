use std::{
    array, mem,
    sync::{Arc, Mutex, PoisonError},
};

use tokio::sync::Semaphore;

/// non-allocating priority semaphore ledger
/// priorities 0 (low) to N-1 (high)
struct PrioSemState<const N: usize> {
    /// idle permits for each priority pool
    available: [usize; N],
    /// number of tasks waiting on queues[n], to be woken on permit
    waiting: [usize; N],
    /// tracks when permits are handed off from one priority level to another
    /// index [i][j] trackes how many permits from pool `i` have been given to a waiter
    /// at priority `j` (thus waking it and getting it on its way)
    handed_off: [[usize; N]; N],
    /// stray waiters: after a dropping permit incremented
    /// `queues[p]` on its behalf but waiter was cancelled
    stale: [usize; N],
}

struct PrioSemInner<const N: usize> {
    /// per-priority cancel-safe queues for waiters to be awoken on
    queues: [Semaphore; N],
    state: Mutex<PrioSemState<N>>,
}

/// Cancellation guard for a task waiting on `queues[p]`
/// If the future for `acquire` is dropped before completing, this thing guarantees either
/// - `waiting[p]` is decremented to account for us no longer waiting
/// - re-routes a just-released permit that was assigned to us, recording the stray wakeup in `stale[p]`
///   and giving the permit to the next eligible waiter
struct WaiterGuard<'a, const N: usize> {
    inner: &'a PrioSemInner<N>,
    prio: usize,
}

impl<const N: usize> Drop for WaiterGuard<'_, N> {
    fn drop(&mut self) {
        let wake = {
            let mut state = self.inner.state.lock().unwrap();
            if state.waiting[self.prio] > 0 {
                // cancelled before any `Permit::drop` claimed our slot, so nothing to do
                state.waiting[self.prio] -= 1;
                None
            } else {
                // a `Permit::drop` already decremented `waiting[self.prio]`, so `handed_off[self.prio][pool_prio]` has
                // been incremented, and it has (or is about to) add a permit to `queues[self.prio]`
                let pool_prio = (0..=self.prio)
                    .find(|&pool_prio| state.handed_off[self.prio][pool_prio] > 0)
                    .expect("handoff invariant violated");
                state.handed_off[self.prio][pool_prio] -= 1;
                state.stale[self.prio] += 1;
                route_release(&mut state, pool_prio)
            }
        };

        if let Some(p) = wake {
            self.inner.queues[p].add_permits(1);
        }
    }
}

pub(crate) struct PrioritySemaphore<const N: usize>(Arc<PrioSemInner<N>>);

/// RAII permit, works just like a standard tokio `OwnedSemaphorePermit`
/// hands off directly to the highest-priority water on drop, or returns to
/// available pool at its priority level
pub(crate) struct PrioritySemaphorePermit<const N: usize> {
    pool_prio: usize,
    inner: Arc<PrioSemInner<N>>,
}

/// hand off a permit freed from `pool_prio` to the highest-priority water, or make it available if none
/// returns `Some(p)` when the caller has to wake a waiter (by adding a permit to `queues[p]` *after* releasing the state mutex)
fn route_release<const N: usize>(state: &mut PrioSemState<N>, pool_prio: usize) -> Option<usize> {
    // top-down
    for prio in (pool_prio..N).rev() {
        if state.waiting[prio] > 0 {
            state.waiting[prio] -= 1;
            state.handed_off[prio][pool_prio] += 1;
            return Some(prio);
        }
    }

    // no waiters to hand off to
    state.available[pool_prio] += 1;
    None
}

impl<const N: usize> Drop for PrioritySemaphorePermit<N> {
    fn drop(&mut self) {
        // TODO: handle poisoning? Shouldn't be possible to be poisoned as long as the prio mutex code never panics
        let maybe_wake_prio = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            route_release(&mut state, self.pool_prio)
        };

        if let Some(p) = maybe_wake_prio {
            self.inner.queues[p].add_permits(1);
        }
    }
}

impl<const N: usize> PrioritySemaphore<N> {
    pub(crate) fn new(caps: [usize; N]) -> Self {
        Self(Arc::new(PrioSemInner {
            queues: array::from_fn(|_| Semaphore::new(0)),
            state: Mutex::new(PrioSemState {
                available: caps,
                waiting: [0; N],
                handed_off: [[0; N]; N],
                stale: [0; N],
            }),
        }))
    }

    #[allow(unused)]
    pub(crate) fn try_acquire(&self, prio: usize) -> Option<PrioritySemaphorePermit<N>> {
        assert!(
            prio < N,
            "priority {prio} out of bounds for {N} available priorities"
        );
        let mut state = self.0.state.lock().unwrap();

        let pool_prio = (0..=prio).find(|&search_prio| state.available[search_prio] > 0)?;
        state.available[pool_prio] -= 1;

        Some(PrioritySemaphorePermit {
            pool_prio,
            inner: self.0.clone(),
        })
    }

    pub(crate) async fn acquire(&self, prio: usize) -> PrioritySemaphorePermit<N> {
        {
            assert!(
                prio < N,
                "priority {prio} out of bounds for {N} available priorities"
            );
            let mut state = self.0.state.lock().unwrap();

            // easy path: 0 <= pool <= prio
            if let Some(pool_prio) =
                (0..=prio).find(|&search_prio| state.available[search_prio] > 0)
            {
                state.available[pool_prio] -= 1;
                return PrioritySemaphorePermit {
                    pool_prio,
                    inner: self.0.clone(),
                };
            }

            // not easy: register ourselves as waiting, unlock, and be async
            state.waiting[prio] += 1;
        }

        // always use protection
        let guard = WaiterGuard {
            inner: &self.0,
            prio,
        };

        loop {
            // park ourselves on `prio`'s semaphore
            // immediately forget the token when we are awakened
            self.0.queues[prio]
                .acquire()
                .await
                .expect("internal semaphore should never be closed")
                .forget();

            // something should be available to us, lock
            let mut state = self.0.state.lock().unwrap();

            // a previously cancelled waiter gave a stale wakeup to this queue, absorb and re-wait
            if state.stale[prio] > 0 {
                state.stale[prio] -= 1;
                continue;
            }

            // disarm the guard: if we get here, our wakeup is valid and a permit can be issued
            mem::forget(guard);

            // we just have to figure out exactly what prio level it comes from
            let pool_prio = (0..=prio).find(|&t| state.handed_off[prio][t] > 0).unwrap();
            state.handed_off[prio][pool_prio] -= 1;

            return PrioritySemaphorePermit {
                pool_prio,
                inner: self.0.clone(),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn prio_sem_basic_prios() {
        let sem = PrioritySemaphore::new([2, 2]);

        let _p1_0 = sem.try_acquire(0).unwrap();
        let _p0_1 = sem.try_acquire(0).unwrap();
        let _p1_0 = sem.try_acquire(1).unwrap();
        let _p1_1 = sem.try_acquire(1).unwrap();
    }
}
