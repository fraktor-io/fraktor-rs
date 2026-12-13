// SPDX-License-Identifier: Apache-2.0

//! The port's lock on loom's mutex.

use alloc::boxed::Box;

use fraktor_actor_port::sync::{LockFactory, RawLock};

/// Makes locks on `loom::sync::Mutex`, so that loom switches threads where
/// the kernel takes and releases a lock it got from the port.
use loom::sync::Mutex;
use loom::sync::MutexGuard;
use std::panic;
use std::sync::TryLockError;
#[derive(Clone, Copy, Debug, Default)]
pub struct LoomLockFactory;

impl LockFactory for LoomLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(LoomRawLock(Mutex::new(())))
  }
}

struct LoomRawLock(Mutex<()>);

// SAFETY: loom's mutex lets one section run at a time, orders the end of one
// section before the start of the next, never lets the thread that holds it in
// again (loom reports that as a deadlock, and a try there fails), and its guard
// releases it when the section returns or unwinds.
unsafe impl RawLock for LoomRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    // The kernel expects the next section to run after one unwinds. loom's
    // mutex takes its inner std mutex with `unwrap`, so a guard dropped while
    // unwinding would poison it for good: the unwind is caught with the
    // guard held, and raised again once the guard is released.
    let guard = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    run_then_release(guard, section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let guard = match self.0.try_lock() {
      | Ok(guard) => guard,
      | Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
      | Err(TryLockError::WouldBlock) => return false,
    };
    run_then_release(guard, section);
    true
  }
}

fn run_then_release(guard: MutexGuard<'_, ()>, section: &mut dyn FnMut()) {
  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(section));
  drop(guard);
  if let Err(payload) = unwound {
    panic::resume_unwind(payload);
  }
}
