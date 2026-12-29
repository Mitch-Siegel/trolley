use std::collections::BinaryHeap;

use crate::runtime::Prio;

use super::{AsymQueueItem, PrioritySemaphorePermit};

pub(super) struct AsymQueueInner<T> {
    seq_counter: u64,
    closed: bool,
    items: BinaryHeap<AsymQueueItem<T>>,
}

pub(super) enum InnerError {
    Closed,
}

impl<T> AsymQueueInner<T> {
    pub(super) const fn new() -> Self {
        Self {
            seq_counter: 0,
            closed: false,
            items: BinaryHeap::new(),
        }
    }

    pub(super) fn push(
        &mut self,
        prio: Prio,
        permit: PrioritySemaphorePermit<2>,
        item: T,
    ) -> Result<(), InnerError> {
        if self.closed {
            return Err(InnerError::Closed);
        }

        let seq = self.seq_counter;
        self.seq_counter += 1;

        self.items.push(AsymQueueItem {
            prio,
            seq,
            permit,
            item,
        });

        Ok(())
    }

    pub(super) fn emplace(&mut self, item: AsymQueueItem<T>) -> Result<(), InnerError> {
        if self.closed {
            return Err(InnerError::Closed);
        }

        self.items.push(item);

        Ok(())
    }

    pub(super) fn pop(&mut self) -> Option<AsymQueueItem<T>> {
        self.items.pop()
    }

    pub(super) const fn closed(&self) -> bool {
        self.closed
    }

    pub(super) const fn close(&mut self) {
        self.closed = true;
    }
}
