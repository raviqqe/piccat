//! A contract lock set.

use alloc::sync::Arc;
use piccat_core::ContractId;
use scc::HashMap;
use tokio::sync::{Mutex, OwnedMutexGuard};

/// A contract lock.
pub type ContractLock = OwnedMutexGuard<()>;

/// A contract lock set.
#[derive(Default)]
pub struct ContractLockSet {
    locks: HashMap<ContractId, Arc<Mutex<()>>>,
}

impl ContractLockSet {
    /// Locks a contract.
    pub async fn lock(&self, contract_id: ContractId) -> ContractLock {
        let lock = self
            .locks
            .entry_async(contract_id)
            .await
            .or_default()
            .clone();

        lock.lock_owned().await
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

    #[tokio::test]
    async fn lock_contract_again() {
        let locks = ContractLockSet::default();

        drop(locks.lock(CONTRACT).await);

        assert!(locks.lock(CONTRACT).now_or_never().is_some());
    }

    #[tokio::test]
    async fn lock_other_contract() {
        let locks = ContractLockSet::default();
        let _lock = locks.lock(CONTRACT).await;

        assert!(locks.lock(OTHER_CONTRACT).now_or_never().is_some());
    }

    #[tokio::test]
    async fn wait_for_locked_contract() {
        let locks = ContractLockSet::default();
        let lock = locks.lock(CONTRACT).await;
        let other_lock = locks.lock(CONTRACT);

        pin!(other_lock);

        assert!(poll!(&mut other_lock).is_pending());

        drop(lock);

        let _lock = other_lock.await;

        assert!(locks.lock(CONTRACT).now_or_never().is_none());
    }

    #[tokio::test]
    async fn lock_other_contracts_during_wait() {
        let locks = ContractLockSet::default();
        let _lock = locks.lock(CONTRACT).await;
        let other_lock = locks.lock(CONTRACT);

        pin!(other_lock);

        assert!(poll!(&mut other_lock).is_pending());

        // Some other contracts almost surely share a map bucket with the first one.
        for id in 2..=17 {
            assert!(locks.lock(ContractId::new(id)).now_or_never().is_some());
        }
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
    }
}
