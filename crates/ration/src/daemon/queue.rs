//! The admission queue (DESIGN.md §5 "Data structure", "Cancellation").
//!
//! A priority queue keyed by `(priority DESC, seq ASC)`; V1 uses priority 0
//! for everything, so it behaves as FIFO. Supports push, peek/pop of the
//! head, removal by job id (client disconnected while queued), 1-based
//! position lookup (for [`ration_proto::Response::Queued`]) and ordered
//! iteration (for [`ration_proto::Update::QueueOrder`]).
//!
//! Implemented as an ordered map rather than a binary heap because removal
//! by id and position lookup are needed as often as pop; queues are short
//! (tens of entries), so every operation is cheap either way.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};

use ration_proto::JobId;

/// Sort key: higher priority first, then lower sequence number first.
type Key = (Reverse<i32>, u64);

/// Priority queue of job ids.
#[derive(Debug, Default)]
pub struct JobQueue {
    order: BTreeMap<Key, JobId>,
    keys: HashMap<JobId, Key>,
    next_seq: u64,
}

impl JobQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a job. Pushing an id that is already queued re-queues it at the
    /// back of its priority band.
    pub fn push(&mut self, id: JobId, priority: i32) {
        self.remove(id);
        let key = (Reverse(priority), self.next_seq);
        self.next_seq += 1;
        self.order.insert(key, id);
        self.keys.insert(id, key);
    }

    /// The job that would be admitted next.
    pub fn peek(&self) -> Option<JobId> {
        self.order.values().next().copied()
    }

    /// Remove and return the head.
    pub fn pop(&mut self) -> Option<JobId> {
        let (_, id) = self.order.pop_first()?;
        self.keys.remove(&id);
        Some(id)
    }

    /// Remove a job wherever it is. Returns whether it was queued.
    pub fn remove(&mut self, id: JobId) -> bool {
        match self.keys.remove(&id) {
            Some(key) => {
                self.order.remove(&key);
                true
            }
            None => false,
        }
    }

    #[allow(dead_code)] // used by tests / kept as API
    pub fn contains(&self, id: JobId) -> bool {
        self.keys.contains_key(&id)
    }

    /// 1-based position of a queued job.
    pub fn position(&self, id: JobId) -> Option<u32> {
        let key = self.keys.get(&id)?;
        Some(self.order.range(..key).count() as u32 + 1)
    }

    /// Queued ids, head first.
    pub fn ids(&self) -> Vec<JobId> {
        self.order.values().copied().collect()
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fifo_at_equal_priority() {
        let mut q = JobQueue::new();
        for id in [5, 3, 9] {
            q.push(id, 0);
        }
        assert_eq!(q.ids(), vec![5, 3, 9]);
        assert_eq!(q.peek(), Some(5));
        assert_eq!(q.pop(), Some(5));
        assert_eq!(q.pop(), Some(3));
        assert_eq!(q.pop(), Some(9));
        assert_eq!(q.pop(), None);
        assert!(q.is_empty());
    }

    #[test]
    fn priority_desc_then_seq_asc() {
        let mut q = JobQueue::new();
        q.push(1, 0);
        q.push(2, 5);
        q.push(3, -1);
        q.push(4, 5);
        q.push(5, 0);
        assert_eq!(q.ids(), vec![2, 4, 1, 5, 3]);
        assert_eq!(q.position(2), Some(1));
        assert_eq!(q.position(4), Some(2));
        assert_eq!(q.position(3), Some(5));
        assert_eq!(q.position(99), None);
    }

    #[test]
    fn remove_and_positions() {
        let mut q = JobQueue::new();
        for id in 1..=4 {
            q.push(id, 0);
        }
        assert!(q.remove(2));
        assert!(!q.remove(2));
        assert!(!q.contains(2));
        assert_eq!(q.ids(), vec![1, 3, 4]);
        assert_eq!(q.position(3), Some(2));
        assert_eq!(q.position(4), Some(3));
        assert_eq!(q.len(), 3);
        // Re-push goes to the back.
        q.push(1, 0);
        assert_eq!(q.ids(), vec![3, 4, 1]);
        assert_eq!(q.len(), 3);
    }
}
