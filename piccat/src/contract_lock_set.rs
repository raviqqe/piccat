//! A set of locks for contracts.

use alloc::{collections::BTreeMap, sync::Arc};
use piccat_core::ContractId;
use std::sync::{Mutex, PoisonError};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

type LockMap = Mutex<BTreeMap<ContractId, Arc<AsyncMutex<()>>>>;

/// A set of locks for contracts.
///
/// A lock can be held across slow operations on its contract without blocking other contracts.
#[derive(Default)]
pub struct ContractLockSet {
    locks: Arc<LockMap>,
}

impl ContractLockSet {
    /// Locks a contract.
    pub async fn lock(&self, contract_id: ContractId) -> ContractLock {
        let reference = LockReference {
            contract_id,
            lock: self
                .locks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(contract_id)
                .or_default()
                .clone(),
            locks: self.locks.clone(),
        };

        ContractLock {
            _guard: reference.lock.clone().lock_owned().await,
            _reference: reference,
        }
    }
}

/// A lock of a contract.
pub struct ContractLock {
    // Release the lock before its reference.
    _guard: OwnedMutexGuard<()>,
    _reference: LockReference,
}

struct LockReference {
    contract_id: ContractId,
    lock: Arc<AsyncMutex<()>>,
    locks: Arc<LockMap>,
}

impl Drop for LockReference {
    fn drop(&mut self) {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);

        // Only the set and this reference have the lock.
        if Arc::strong_count(&self.lock) == 2 {
            locks.remove(&self.contract_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, poll};
    use tokio::pin;

    const CONTRACT: ContractId = ContractId::new(1);
    const OTHER_CONTRACT: ContractId = ContractId::new(2);

    fn count(locks: &ContractLockSet) -> usize {
        locks.locks.lock().unwrap().len()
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
}
