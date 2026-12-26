//! An order result notifier.

use tokio::sync::broadcast::{Receiver, Sender};
use uuid::Uuid;

pub(crate) const CAPACITY: usize = 1024;

/// An order result notifier.
#[derive(Clone)]
pub struct OrderResultNotifier {
    sender: Sender<(Uuid, Uuid)>,
}

impl OrderResultNotifier {
    /// Creates an order result notifier.
    pub fn new() -> Self {
        Self {
            sender: Sender::new(CAPACITY),
        }
    }

    /// Notifies an order result.
    pub fn notify(&self, account: Uuid, order_id: Uuid) {
        // No one might be subscribing.
        self.sender.send((account, order_id)).ok();
    }

    /// Subscribes to accounts and order IDs of order results.
    pub fn subscribe(&self) -> Receiver<(Uuid, Uuid)> {
        self.sender.subscribe()
    }
}

impl Default for OrderResultNotifier {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{LIVE_ACCOUNT, PAPER_ACCOUNT};
    use tokio::sync::broadcast::error::TryRecvError;

    #[test]
    fn notify_subscriber() {
        let notifier = OrderResultNotifier::new();
        let mut receiver = notifier.subscribe();
        let order_id = Uuid::now_v7();

        notifier.notify(LIVE_ACCOUNT, order_id);

        assert_eq!(receiver.try_recv(), Ok((LIVE_ACCOUNT, order_id)));
        assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn notify_subscribers_in_order() {
        let notifier = OrderResultNotifier::new();
        let mut receiver = notifier.subscribe();
        let mut other_receiver = notifier.subscribe();
        let order_id = Uuid::now_v7();
        let other_order_id = Uuid::now_v7();

        notifier.notify(LIVE_ACCOUNT, order_id);
        notifier.notify(PAPER_ACCOUNT, other_order_id);

        for receiver in [&mut receiver, &mut other_receiver] {
            assert_eq!(receiver.try_recv(), Ok((LIVE_ACCOUNT, order_id)));
            assert_eq!(receiver.try_recv(), Ok((PAPER_ACCOUNT, other_order_id)));
        }
    }

    #[test]
    fn notify_subscriber_through_clone() {
        let notifier = OrderResultNotifier::new();
        let mut receiver = notifier.subscribe();
        let order_id = Uuid::now_v7();

        notifier.clone().notify(LIVE_ACCOUNT, order_id);

        assert_eq!(receiver.try_recv(), Ok((LIVE_ACCOUNT, order_id)));
    }

    #[test]
    fn skip_notification_before_subscription() {
        let notifier = OrderResultNotifier::new();

        notifier.notify(LIVE_ACCOUNT, Uuid::now_v7());

        assert_eq!(notifier.subscribe().try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn drop_oldest_notification_beyond_capacity() {
        let notifier = OrderResultNotifier::new();
        let mut receiver = notifier.subscribe();
        let order_ids = [(); CAPACITY + 1].map(|()| Uuid::now_v7());

        for order_id in order_ids {
            notifier.notify(LIVE_ACCOUNT, order_id);
        }

        assert_eq!(receiver.try_recv(), Err(TryRecvError::Lagged(1)));
        assert_eq!(receiver.try_recv(), Ok((LIVE_ACCOUNT, order_ids[1])));
    }

    #[test]
    fn close_subscription_on_drop() {
        let notifier = OrderResultNotifier::new();
        let mut receiver = notifier.subscribe();

        drop(notifier);

        assert_eq!(receiver.try_recv(), Err(TryRecvError::Closed));
    }
}
