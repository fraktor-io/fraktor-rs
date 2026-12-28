// SPDX-License-Identifier: Apache-2.0

//! The port's lock on loom's mutex, in the two forms that the port allows: one
//! that only runs closed sections, and one that is also taken in one call and
//! released in another (#2457).

use alloc::boxed::Box;
use core::cell::Cell;
use core::mem;
use std::panic;
use std::sync::TryLockError;
use std::thread_local;

use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};
use loom::sync::{Condvar, Mutex, MutexGuard};

thread_local! {
  // loom runs every thread of a model on the thread that started the model.
  static IN_USE: Cell<LoomLock> = const { Cell::new(LoomLock::SectionsOnly) };
}

/// The lock that [`LoomLockFactory`] makes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LoomLock {
  /// It keeps the port's `try_acquire` and `release`, so the kernel runs every
  /// section in `lock` or `try_lock`.
  #[default]
  SectionsOnly,
  /// It writes `try_acquire` and `release`, as the locks that the crates ship
  /// do, so the kernel takes a free lock with them.
  TakeAndRelease,
  /// `TakeAndRelease`, broken: its `release` wakes no thread that waits. The
  /// end of a closed section still does.
  ReleaseWakesNobody,
}

impl LoomLock {
  /// The locks that keep the port's contract.
  pub const SOUND: [Self; 2] = [Self::SectionsOnly, Self::TakeAndRelease];

  /// Returns the lock that the models of this thread get now.
  #[must_use]
  pub fn in_use() -> Self {
    IN_USE.get()
  }

  /// Runs `body`, whose models get this lock.
  pub fn run<R>(self, body: impl FnOnce() -> R) -> R {
    let _before = Before(IN_USE.replace(self));
    body()
  }
}

/// Puts the lock back that was in use before, also when `body` unwinds.
struct Before(LoomLock);

impl Drop for Before {
  fn drop(&mut self) {
    IN_USE.set(self.0);
  }
}

/// Makes locks on `loom::sync::Mutex`, so that loom switches threads where
/// the kernel takes and releases a lock it got from the port. [`LoomLock::run`]
/// says which lock it makes.
#[derive(Clone, Copy, Debug, Default)]
pub struct LoomLockFactory;

impl LockFactory for LoomLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    match LoomLock::in_use() {
      | LoomLock::SectionsOnly => Box::new(SectionsOnlyLock(Mutex::new(()))),
      | LoomLock::TakeAndRelease => Box::new(TakeAndReleaseLock::new(true)),
      | LoomLock::ReleaseWakesNobody => Box::new(TakeAndReleaseLock::new(false)),
    }
  }
}

struct SectionsOnlyLock(Mutex<()>);

// SAFETY: loom's mutex lets one section run at a time, orders the end of one
// section before the start of the next, never lets the thread that holds it in
// again (loom reports that as a deadlock, and a try there fails), and its guard
// releases it when the section returns or unwinds.
unsafe impl RawLock for SectionsOnlyLock {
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

/// A flag under loom's mutex, and a condition variable for the threads that
/// wait until it is down. The mutex is held only to look at the flag and to
/// change it. No guard lives while a section runs, so one that unwinds poisons
/// nothing.
struct TakeAndReleaseLock {
  held: Mutex<bool>,
  freed: Condvar,
  release_wakes: bool,
}

impl TakeAndReleaseLock {
  fn new(release_wakes: bool) -> Self {
    Self { held: Mutex::new(false), freed: Condvar::new(), release_wakes }
  }

  fn flag(&self) -> MutexGuard<'_, bool> {
    self.held.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  /// Raises the flag and returns `true` when it was down.
  fn take(&self) -> bool {
    !mem::replace(&mut *self.flag(), true)
  }

  fn let_go(&self, wake: bool) {
    *self.flag() = false;
    if wake {
      self.freed.notify_one();
    }
  }
}

/// Ends a closed section when it returns and when it unwinds.
struct SectionEnd<'a>(&'a TakeAndReleaseLock);

impl Drop for SectionEnd<'_> {
  fn drop(&mut self) {
    self.0.let_go(true);
  }
}

// SAFETY: whoever finds the flag down raises it under the mutex, and only its
// holder lowers it, so one holder at a time runs, also when the same thread
// asks again (`lock` then waits forever, which loom reports as a deadlock).
// Every holder takes the mutex after the last one gave it back with the flag
// down, which orders their writes. `SectionEnd` lowers the flag when a section
// unwinds. A `release` that wakes nobody still lowers the flag.
unsafe impl RawLock for TakeAndReleaseLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let mut held = self.flag();
    while *held {
      held = self.freed.wait(held).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
    *held = true;
    drop(held);
    let _end = SectionEnd(self);
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    if !self.take() {
      return false;
    }
    let _end = SectionEnd(self);
    section();
    true
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    if self.take() {
      Ok(())
    } else {
      Err(AcquireRefusal::Held)
    }
  }

  unsafe fn release(&self) {
    self.let_go(self.release_wakes);
  }
}
