// SPDX-License-Identifier: Apache-2.0

//! A factory that wraps every lock of another in an [`OwnerCheckedLock`].

use alloc::boxed::Box;

use fraktor_actor_port::sync::{LockFactory, RawLock};

use crate::owner_checked_lock::OwnerCheckedLock;

/// Wraps the locks of `F`, so that an adaptor or the kernel turns detection
/// on for every lock a factory makes without touching the lock sites.
///
/// `LockFactory::new_lock` takes no name, so a lock made through the trait
/// is named `"unnamed"`; [`new_named_lock`](Self::new_named_lock) is the
/// change the port would need to name it.
pub struct OwnerCheckedLockFactory<F> {
  inner: F,
}

impl<F: LockFactory> OwnerCheckedLockFactory<F> {
  /// Wraps the locks `inner` makes.
  pub const fn new(inner: F) -> Self {
    Self { inner }
  }

  /// Returns a new lock with a name that its panic shows.
  pub fn new_named_lock(&self, name: &'static str) -> Box<dyn RawLock> {
    Box::new(OwnerCheckedLock::new(self.inner.new_lock(), name))
  }
}

impl<F: LockFactory> LockFactory for OwnerCheckedLockFactory<F> {
  fn new_lock(&self) -> Box<dyn RawLock> {
    self.new_named_lock("unnamed")
  }
}
