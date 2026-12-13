// SPDX-License-Identifier: Apache-2.0

//! A copy of the kernel's private spin lock behind the port's `RawLock`.

use fraktor_actor_port::sync::RawLock;

/// The lock `SpinLockFactory` makes, copied because the kernel keeps it
/// private.
#[derive(Default)]
pub struct SpinRawLock(spin::Mutex<()>);

// SAFETY: `spin::Mutex` lets one guard live at a time and runs `section`
// once under it; taking it is an acquire and dropping the guard a release.
// Taking it again on the same thread spins forever and never enters. The
// guard drops when `section` unwinds, and a spin lock has no poisoning.
unsafe impl RawLock for SpinRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let Some(_guard) = self.0.try_lock() else {
      return false;
    };
    section();
    true
  }
}
