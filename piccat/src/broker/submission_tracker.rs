//! An order submission tracker.

use alloc::{collections::BTreeSet, sync::Arc};
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::task::{AbortHandle, JoinHandle};
use tokio_util::task::TaskTracker;
use uuid::Uuid;

/// An order submission tracker.
#[derive(Clone, Default)]
pub struct SubmissionTracker {
    tasks: TaskTracker,
    submissions: Arc<Mutex<Vec<(Uuid, AbortHandle)>>>,
}

impl SubmissionTracker {
    /// Creates an order submission tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Spawns an order submission unless the tracker is closed.
    pub fn spawn<T: Send + 'static>(
        &self,
        order_id: Uuid,
        submission: impl Future<Output = T> + Send + 'static,
    ) -> Option<JoinHandle<T>> {
        let mut submissions = self.submissions();

        if self.tasks.is_closed() {
            return None;
        }

        let handle = self.tasks.spawn(submission);

        submissions.retain(|(_, handle)| !handle.is_finished());
        submissions.push((order_id, handle.abort_handle()));

        Some(handle)
    }

    /// Closes the tracker and waits for order submissions.
    pub async fn close(&self) {
        {
            // Hold the lock so that no submission starts after closing.
            let _submissions = self.submissions();

            self.tasks.close();
        }

        self.tasks.wait().await;
    }

    /// Returns IDs of unfinished orders.
    pub fn unfinished_order_ids(&self) -> BTreeSet<Uuid> {
        self.submissions()
            .iter()
            .filter(|(_, handle)| !handle.is_finished())
            .map(|(id, _)| *id)
            .collect()
    }

    fn submissions(&self) -> MutexGuard<'_, Vec<(Uuid, AbortHandle)>> {
        self.submissions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::{
        future::{pending, ready},
        pin::pin,
    };
    use futures::poll;
    use tokio::sync::oneshot::channel;

    #[tokio::test]
    async fn wait_for_submission() {
        let tracker = SubmissionTracker::new();
        let (sender, receiver) = channel::<()>();
        let id = Uuid::now_v7();

        tracker.spawn(id, receiver).unwrap();

        let mut closure = pin!(tracker.close());

        assert!(poll!(&mut closure).is_pending());
        assert_eq!(tracker.unfinished_order_ids(), [id].into());

        sender.send(()).unwrap();
        closure.await;

        assert!(tracker.unfinished_order_ids().is_empty());
    }

    #[tokio::test]
    async fn list_unfinished_orders() {
        let tracker = SubmissionTracker::new();
        let id = Uuid::now_v7();

        tracker
            .spawn(Uuid::now_v7(), ready(()))
            .unwrap()
            .await
            .unwrap();
        tracker.spawn(id, pending::<()>()).unwrap();

        assert_eq!(tracker.unfinished_order_ids(), [id].into());
    }

    #[tokio::test]
    async fn reject_submission_after_closing() {
        let tracker = SubmissionTracker::new();

        tracker.close().await;

        assert!(tracker.spawn(Uuid::now_v7(), ready(())).is_none());
    }
}
