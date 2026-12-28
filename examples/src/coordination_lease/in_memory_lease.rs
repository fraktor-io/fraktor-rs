// SPDX-License-Identifier: Apache-2.0

use std::future;

use fraktor_coordination::lease::{holds_lease, Lease, LeaseFuture, LeaseLostCallback, LeaseSettings};

use super::LeaseCoordinator;

/// The lease of one owner, which competes with the other owners at a [`LeaseCoordinator`].
///
/// An operation is done when its method returns, as [`Lease`] asks for a start at the call. The
/// returned future only holds the answer, so dropping it changes nothing.
pub struct InMemoryLease {
  settings: LeaseSettings,
  coordinator: LeaseCoordinator,
}

impl InMemoryLease {
  /// Creates the lease that `settings` name, kept by `coordinator`.
  #[must_use]
  pub const fn new(settings: LeaseSettings, coordinator: LeaseCoordinator) -> Self {
    Self { settings, coordinator }
  }

  fn start_acquire(&self, lease_lost: Option<LeaseLostCallback>) -> LeaseFuture {
    let answer = self.coordinator.acquire(self.settings.lease_name(), self.settings.owner_name(), lease_lost);
    Box::pin(future::ready(answer))
  }
}

impl Lease for InMemoryLease {
  fn settings(&self) -> &LeaseSettings {
    &self.settings
  }

  fn acquire(&self) -> LeaseFuture {
    self.start_acquire(None)
  }

  fn acquire_with_callback(&self, lease_lost: LeaseLostCallback) -> LeaseFuture {
    self.start_acquire(Some(lease_lost))
  }

  fn release(&self) -> LeaseFuture {
    let answer = self.coordinator.release(self.settings.lease_name(), self.settings.owner_name());
    Box::pin(future::ready(answer))
  }

  fn check_lease(&self) -> bool {
    holds_lease(self.coordinator.holder(self.settings.lease_name()).as_deref(), self.settings.owner_name())
  }
}
