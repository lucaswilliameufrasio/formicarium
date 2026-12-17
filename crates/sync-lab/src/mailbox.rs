use std::collections::VecDeque;
use std::sync::Mutex;

use tokio::sync::Notify;

struct Inner<T> {
    queue: VecDeque<T>,
    capacity: usize,
    closed: bool,
    max_len: usize,
    dropped: u64,
}

pub struct BoundedMailbox<T> {
    inner: Mutex<Inner<T>>,
    notify: Notify,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MailboxStats {
    pub max_len: u64,
    pub dropped: u64,
    pub capacity: usize,
}

impl<T> BoundedMailbox<T> {
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            inner: Mutex::new(Inner {
                queue: VecDeque::with_capacity(capacity),
                capacity,
                closed: false,
                max_len: 0,
                dropped: 0,
            }),
            notify: Notify::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<T>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Enqueue a state snapshot. When the bounded queue is full, the oldest
    /// queued snapshot is dropped so the newest authorized state still wins.
    pub fn push(&self, item: T) -> bool {
        let mut inner = self.lock();
        if inner.closed {
            return false;
        }
        if inner.queue.len() >= inner.capacity {
            inner.queue.pop_front();
            inner.dropped = inner.dropped.saturating_add(1);
        }
        inner.queue.push_back(item);
        inner.max_len = inner.max_len.max(inner.queue.len());
        drop(inner);
        self.notify.notify_one();
        true
    }

    pub async fn pop(&self) -> Option<T> {
        loop {
            let notified = self.notify.notified();
            {
                let mut inner = self.lock();
                if let Some(item) = inner.queue.pop_front() {
                    return Some(item);
                }
                if inner.closed {
                    return None;
                }
            }
            notified.await;
        }
    }

    pub fn close(&self) {
        let mut inner = self.lock();
        inner.closed = true;
        drop(inner);
        self.notify.notify_waiters();
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.lock().queue.len()
    }

    pub fn stats(&self) -> MailboxStats {
        let inner = self.lock();
        MailboxStats {
            max_len: inner.max_len as u64,
            dropped: inner.dropped,
            capacity: inner.capacity,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_queue_drops_oldest_and_tracks_peak() {
        let mailbox = BoundedMailbox::new(2);
        assert!(mailbox.push(1));
        assert!(mailbox.push(2));
        assert!(mailbox.push(3));
        let stats = mailbox.stats();
        assert_eq!(stats.max_len, 2);
        assert_eq!(stats.dropped, 1);
        assert_eq!(stats.capacity, 2);
        assert_eq!(mailbox.len(), 2);
        assert_eq!(mailbox.pop().await, Some(2));
        assert_eq!(mailbox.pop().await, Some(3));
        mailbox.close();
        assert_eq!(mailbox.pop().await, None);
    }

    #[tokio::test]
    async fn pop_waits_for_pending_push() {
        let mailbox = std::sync::Arc::new(BoundedMailbox::new(1));
        let producer = mailbox.clone();
        let task = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            producer.push(42);
            producer.close();
        });
        assert_eq!(mailbox.pop().await, Some(42));
        assert_eq!(mailbox.pop().await, None);
        task.await.unwrap();
    }
}
