// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_coordination::lease::{can_acquire, holds_lease, LeaseError, LeaseLostCallback};

struct Holding {
  owner: String,
  lease_lost: Option<LeaseLostCallback>,
}

/// Knows which owner holds each lease. It stands for the lease resource, such as a database.
///
/// Clones share their state.
#[derive(Clone, Default)]
pub struct LeaseCoordinator {
  holdings: Arc<Mutex<BTreeMap<String, Holding>>>,
}

impl LeaseCoordinator {
  fn holdings(&self) -> Result<MutexGuard<'_, BTreeMap<String, Holding>>, LeaseError> {
    self.holdings.lock().map_err(|_| LeaseError::Failed("the lease coordinator is broken".to_owned()))
  }

  /// Gives `lease` to `owner` and returns `true`, unless another owner holds it.
  ///
  /// An owner that acquires its lease again keeps it, and its new callback replaces the old one.
  pub(super) fn acquire(
    &self,
    lease: &str,
    owner: &str,
    lease_lost: Option<LeaseLostCallback>,
  ) -> Result<bool, LeaseError> {
    let mut holdings = self.holdings()?;
    if !can_acquire(holdings.get(lease).map(|holding| holding.owner.as_str()), owner) {
      return Ok(false);
    }
    let replaced = holdings.insert(lease.to_owned(), Holding { owner: owner.to_owned(), lease_lost });
    // The old callback belongs to the caller, so it is dropped after the lock.
    drop(holdings);
    drop(replaced);
    Ok(true)
  }

  /// Frees `lease` when `owner` holds it. A lease of another owner stays as it is.
  ///
  /// Returns `true`, because `owner` does not hold the lease in either case.
  pub(super) fn release(&self, lease: &str, owner: &str) -> Result<bool, LeaseError> {
    let mut holdings = self.holdings()?;
    let is_holder = holds_lease(holdings.get(lease).map(|holding| holding.owner.as_str()), owner);
    let released = if is_holder { holdings.remove(lease) } else { None };
    drop(holdings);
    drop(released);
    Ok(true)
  }

  /// Returns the owner that holds `lease`.
  #[must_use]
  pub fn holder(&self, lease: &str) -> Option<String> {
    self.holdings().ok()?.get(lease).map(|holding| holding.owner.clone())
  }

  /// Takes `lease` away from its holder, as a lease resource does after missed heartbeats, and
  /// tells the holder `reason`. Returns whether anyone held it.
  ///
  /// # Errors
  ///
  /// Fails when a thread panicked while it changed the holdings.
  pub fn revoke(&self, lease: &str, reason: LeaseError) -> Result<bool, LeaseError> {
    let revoked = self.holdings()?.remove(lease);
    let Some(Holding { lease_lost, .. }) = revoked else {
      return Ok(false);
    };
    if let Some(lease_lost) = lease_lost {
      lease_lost(Some(reason));
    }
    Ok(true)
  }
}
