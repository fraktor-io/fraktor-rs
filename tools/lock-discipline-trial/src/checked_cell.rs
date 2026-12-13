// SPDX-License-Identifier: Apache-2.0

//! The detector of #1294 placed where the design puts it: inside the
//! kernel's `LockCell`, which can name the call sites.

use alloc::boxed::Box;
use core::cell::UnsafeCell;
use core::panic::Location;
use core::ptr;

use fraktor_actor_port::sync::RawLock;
use portable_atomic::{AtomicPtr, Ordering};

use crate::context::host_context;
use crate::owner_record::OwnerRecord;

/// A `LockCell` that remembers the context holding it and where it took the
/// lock, and panics with both sites when that context takes it again.
///
/// `with` is generic, not called through `dyn`, so `#[track_caller]` reaches
/// the caller; the port's `RawLock::lock` cannot.
pub struct CheckedCell<T> {
  lock: Box<dyn RawLock>,
  owner: OwnerRecord,
  held_at: AtomicPtr<Location<'static>>,
  name: &'static str,
  value: UnsafeCell<T>,
}

// SAFETY: the value moves with the cell, so the cell is `Send` when `T` is.
unsafe impl<T: Send> Send for CheckedCell<T> {}
// SAFETY: every access to the value goes through `with`, which holds the
// lock; the `RawLock` contract lets one section run at a time.
unsafe impl<T: Send> Sync for CheckedCell<T> {}

impl<T> CheckedCell<T> {
  /// Puts `value` behind `lock`, under a name that a re-entry panic shows.
  pub fn new(lock: Box<dyn RawLock>, name: &'static str, value: T) -> Self {
    Self {
      lock,
      owner: OwnerRecord::new(),
      held_at: AtomicPtr::new(ptr::null_mut()),
      name,
      value: UnsafeCell::new(value),
    }
  }

  /// Runs `f` on the value while holding the lock, as `LockCell::with`.
  #[track_caller]
  pub fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
    let caller = Location::caller();
    let context = host_context();
    if let Some(context) = context.filter(|_| self.owner.is_held_by(context)) {
      self.reentered(context, caller);
    }
    let mut f = Some(f);
    let mut result = None;
    let value = self.value.get();
    self.lock.lock(&mut || {
      let _mark = self.owner.mark(context);
      self.held_at.store(ptr::from_ref(caller).cast_mut(), Ordering::Relaxed);
      let f = f.take().expect("RawLock::lock runs the section only once");
      // SAFETY: the lock is held, so no other section of this cell runs and
      // no other reference to the value exists until the section ends.
      result = Some(f(unsafe { &mut *value }));
    });
    result.expect("RawLock::lock runs the section")
  }

  #[cold]
  #[inline(never)]
  fn reentered(&self, context: usize, caller: &Location<'_>) -> ! {
    // SAFETY: `held_at` holds null or a `&'static Location`, so any value
    // read from it is null or valid for as long as the program runs.
    let held_at = unsafe { self.held_at.load(Ordering::Relaxed).as_ref() };
    match held_at {
      | Some(held_at) => panic!(
        "lock `{}` taken again at {caller} by execution context {context}, which took it at {held_at} (re-entrant lock)",
        self.name
      ),
      | None => panic!("lock `{}` taken again at {caller} by execution context {context} (re-entrant lock)", self.name),
    }
  }
}
