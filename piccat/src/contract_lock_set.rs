//! A set of locks for contracts.

use alloc::sync::Arc;
use piccat_core::ContractId;
use scc::HashMap;
use tokio::sync::{Mutex, OwnedMutexGuard};

type LockMap = HashMap<ContractId, CountedLock>;

/// A set of locks for contracts.
///
/// A lock can be held across slow operations on its contract without blocking other contracts.
#[derive(Default)]
pub struct ContractLockSet {
    // Access the map only synchronously. A synchronous access on a drop can block a worker thread
    // forever if it waits for an asynchronous one on the same thread.
    locks: Arc<LockMap>,
}

impl ContractLockSet {
    /// Locks a contract.
    pub async fn lock(&self, contract_id: ContractId) -> ContractLock {
        let lock = {
            let mut entry = self.locks.entry_sync(contract_id).or_default();

            entry.count += 1;
            entry.lock.clone()
        };
        let reference = LockReference {
            contract_id,
            locks: self.locks.clone(),
        };

        ContractLock {
            _guard: lock.lock_owned().await,
            _reference: reference,
        }
    }
}

#[derive(Default)]
struct CountedLock {
    lock: Arc<Mutex<()>>,
    count: usize,
}

/// A lock of a contract.
pub struct ContractLock {
    // Release the lock before its reference.
    _guard: OwnedMutexGuard<()>,
    _reference: LockReference,
}

struct LockReference {
    contract_id: ContractId,
    locks: Arc<LockMap>,
}

impl Drop for LockReference {
    fn drop(&mut self) {
        self.locks.remove_if_sync(&self.contract_id, |lock| {
            lock.count -= 1;
            lock.count == 0
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::sync::atomic::{AtomicBool, Ordering};
    use futures::{FutureExt, poll};
    use tokio::{pin, spawn, task::yield_now};

    const CONTRACT: ContractId = ContractId::new(1);
    const OTHER_CONTRACT: ContractId = ContractId::new(2);

    fn count(locks: &ContractLockSet) -> usize {
        locks.locks.len()
    }

    #[tokio::test]
    async fn lock_contract_again() {
        let locks = ContractLockSet::default();

        drop(locks.lock(CONTRACT).await);

        assert_eq!(count(&locks), 0);
        assert!(locks.lock(CONTRACT).now_or_never().is_some());
    }

    #[tokio::test]
    async fn lock_other_contract() {
        let locks = ContractLockSet::default();
        let _lock = locks.lock(CONTRACT).await;

        assert!(locks.lock(OTHER_CONTRACT).now_or_never().is_some());
        assert_eq!(count(&locks), 1);
    }

    #[tokio::test]
    async fn wait_for_locked_contract() {
        let locks = ContractLockSet::default();
        let lock = locks.lock(CONTRACT).await;
        let other_lock = locks.lock(CONTRACT);

        pin!(other_lock);

        assert!(poll!(&mut other_lock).is_pending());

        drop(lock);

        let lock = other_lock.await;

        assert!(locks.lock(CONTRACT).now_or_never().is_none());
        assert_eq!(count(&locks), 1);

        drop(lock);

        assert_eq!(count(&locks), 0);
    }

    #[tokio::test]
    async fn remove_lock_after_cancelled_wait() {
        let locks = ContractLockSet::default();
        let lock = locks.lock(CONTRACT).await;
        let mut other_lock = Box::pin(locks.lock(CONTRACT));

        assert!(poll!(&mut other_lock).is_pending());

        drop(lock);
        drop(other_lock);

        assert_eq!(count(&locks), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn exclude_concurrent_locks_of_contract() {
        let locks = Arc::new(ContractLockSet::default());
        let locked = Arc::new(AtomicBool::new(false));

        for task in (0..8)
            .map(|_| {
                let locks = locks.clone();
                let locked = locked.clone();

                spawn(async move {
                    for _ in 0..10_000 {
                        let _lock = locks.lock(CONTRACT).await;

                        assert!(!locked.swap(true, Ordering::Relaxed));
                        yield_now().await;
                        locked.store(false, Ordering::Relaxed);
                    }
                })
            })
            .collect::<Vec<_>>()
        {
            task.await.unwrap();
        }

        assert_eq!(count(&locks), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remove_lock_after_concurrent_cancelled_waits() {
        let locks = Arc::new(ContractLockSet::default());

        for _ in 0..10_000 {
            for task in [0; 4].map(|_| {
                let locks = locks.clone();

                spawn(async move {
                    drop(locks.lock(CONTRACT).now_or_never());
                })
            }) {
                task.await.unwrap();
            }

            assert_eq!(count(&locks), 0);
        }
    }
}
