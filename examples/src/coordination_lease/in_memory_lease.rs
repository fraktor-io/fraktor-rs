// SPDX-License-Identifier: Apache-2.0

use fraktor_coordination::lease::{Lease, LeaseFuture, LeaseLostCallback, LeaseSettings};

use super::LeaseCoordinator;

/// The lease of one owner, which competes with the other owners at a [`LeaseCoordinator`].
///
/// The returned futures do their work when they are polled.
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
    let coordinator = self.coordinator.clone();
    let (lease, owner) = (self.settings.lease_name().to_owned(), self.settings.owner_name().to_owned());
    Box::pin(async move { coordinator.acquire(&lease, &owner, lease_lost) })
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
    let coordinator = self.coordinator.clone();
    let (lease, owner) = (self.settings.lease_name().to_owned(), self.settings.owner_name().to_owned());
    Box::pin(async move { coordinator.release(&lease, &owner) })
  }

  fn check_lease(&self) -> bool {
    self.coordinator.holder(self.settings.lease_name()).as_deref() == Some(self.settings.owner_name())
  }
}
