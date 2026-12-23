// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A value that the kernel reaches only through a lock.

use alloc::boxed::Box;
use core::cell::UnsafeCell;
use core::panic::Location;
use core::ptr;

use fraktor_actor_port::sync::{AcquireRefusal, RawLock};
use portable_atomic::{AtomicPtr, Ordering};

use super::spin_lock_factory::SpinRawLock;
use super::OwnerRecord;

#[cfg(test)]
#[path = "lock_cell_test.rs"]
mod tests;

/// Storage for the underlying [`RawLock`] of a [`LockCell`].
pub(crate) trait LockStorage: Send + Sync {
  /// The lock as the cell calls it: through `dyn`, or directly where the
  /// kernel knows its type.
  type Raw: RawLock + ?Sized;

  /// Returns the stored lock.
  fn raw(&self) -> &Self::Raw;
}

impl LockStorage for Box<dyn RawLock> {
  type Raw = dyn RawLock;

  #[inline]
  fn raw(&self) -> &Self::Raw {
    &**self
  }
}

impl LockStorage for SpinRawLock {
  type Raw = Self;

  #[inline]
  fn raw(&self) -> &Self {
    self
  }
}

/// A place in the code that takes a lock. It is passed next to the context of
/// the taker, because a struct of both does not fit in registers: every take
/// would write it to the stack (#2379).
type Place = &'static Location<'static>;

/// A lock with the record of who holds it and where that context took it.
///
/// It does not know the value that the lock guards, so the code that waits is
/// compiled once for each kind of lock, and not once for each value (#2379).
struct RecordedLock<L> {
  storage: L,
  owner: OwnerRecord,
  held_at: AtomicPtr<Location<'static>>,
  name: &'static str,
}

/// A [`RecordedLock`] taken without a closed section. Dropping it lets the
/// lock go, when the code that holds it returns and when it unwinds.
struct Acquired<'a, L: LockStorage>(&'a RecordedLock<L>);

impl<L: LockStorage> Drop for Acquired<'_, L> {
  #[inline]
  fn drop(&mut self) {
    // The record goes first: once the lock is free the next holder may have
    // written its own name, and clearing the record then would erase it.
    self.0.owner.clear();
    // SAFETY: only `RecordedLock::try_acquire` makes this value, right after
    // the raw lock's `try_acquire` took the lock, and only this drop lets it
    // go. The value stays inside the call of `LockCell` that made it, so it
    // drops in the context that took the lock.
    unsafe { self.0.storage.raw().release() };
  }
}

impl<L> RecordedLock<L> {
  /// Returns a lock that no one holds, under `name`, which a re-entry panic
  /// shows.
  const fn new(storage: L, name: &'static str) -> Self {
    Self { storage, owner: OwnerRecord::new(), held_at: AtomicPtr::new(ptr::null_mut()), name }
  }
}

impl<L: LockStorage> RecordedLock<L> {
  /// Takes the lock when it is free now and records that `context` took it at
  /// `place`. Otherwise returns why the raw lock took nothing.
  #[inline]
  fn try_acquire(&self, context: Option<usize>, place: Place) -> Result<Acquired<'_, L>, AcquireRefusal> {
    self.storage.raw().try_acquire()?;
    let acquired = Acquired(self);
    self.owner.record(context);
    self.record_place(place);
    Ok(acquired)
  }

  /// Runs `section` once in a closed section of the lock, after `try_acquire`
  /// returned `refusal`. Waits when the lock is held, or panics when `context`
  /// holds it further out on its call stack.
  #[cold]
  #[inline(never)]
  fn run_section(&self, refusal: AcquireRefusal, context: Option<usize>, place: Place, section: &mut dyn FnMut()) {
    // The refusal does not say whether a lock that only runs sections is free,
    // and `lock` is for a lock that is held.
    if refusal == AcquireRefusal::SectionsOnly && self.try_section(context, place, section) {
      return;
    }
    if self.owner.is_held_by(context) {
      self.reentered(place);
    }
    self.storage.raw().lock(&mut || self.run_recorded(context, place, section));
  }

  /// Runs `section` once in a closed section of the lock and returns `true`
  /// when the lock is free now, and returns `false` at once otherwise.
  fn try_section(&self, context: Option<usize>, place: Place, section: &mut dyn FnMut()) -> bool {
    self.storage.raw().try_lock(&mut || self.run_recorded(context, place, section))
  }

  /// Runs `section` with `context` and `place` recorded. The raw lock is held.
  fn run_recorded(&self, context: Option<usize>, place: Place, section: &mut dyn FnMut()) {
    let _mark = self.owner.mark(context);
    self.record_place(place);
    section();
  }

  #[inline]
  fn record_place(&self, place: Place) {
    self.held_at.store(ptr::from_ref(place).cast_mut(), Ordering::Relaxed);
  }

  #[cold]
  #[inline(never)]
  fn reentered(&self, place: Place) -> ! {
    // SAFETY: `held_at` holds null or a `&'static Location`, and only the
    // holder, which is the caller here, stores into it.
    match unsafe { self.held_at.load(Ordering::Relaxed).as_ref() } {
      | Some(held_at) => {
        panic!("lock `{}` taken again at {place} by the context that took it at {held_at} (re-entrant lock)", self.name)
      },
      | None => panic!("lock `{}` taken again at {place} by the context that holds it (re-entrant lock)", self.name),
    }
  }
}

/// A value guarded by a [`RawLock`], reached only inside [`with`](Self::with).
///
/// No user code runs inside the lock: the
/// closure gets the `&mut T` and nothing else, so it cannot reach an actor, a
/// reference or a handler. A closure only moves values in and out; a value
/// that may run user code when it is dropped, such as an envelope, is moved
/// out and dropped after `with` returns.
///
/// The cell records the execution context that holds it and where it took
/// it (#1294). A context that takes it again further in on its call stack
/// panics with the cell's name and both places, instead of waiting for
/// itself forever.
///
/// A lock that offers `RawLock::try_acquire` is taken with it while it is
/// free, and the closure runs without a `dyn` call around it (#2379). A lock
/// that is held, or that only runs closed sections, runs the closure in one.
/// The record and the panic are the same either way, and only a lock that was
/// found held is waited for.
pub(crate) struct LockCell<T, L = Box<dyn RawLock>> {
  lock: RecordedLock<L>,
  value: UnsafeCell<T>,
}

/// A [`LockCell`] backed by a spin lock so it can live in a `static`.
pub(crate) type StaticLockCell<T> = LockCell<T, SpinRawLock>;

// SAFETY: the value moves with the cell, so the cell is `Send` when `T` and
// the lock storage are.
unsafe impl<T: Send, L: Send> Send for LockCell<T, L> {}
// SAFETY: every access to the value goes through `with` or `try_with`, which
// hold the lock; the `RawLock` contract lets one context at a time hold it. As
// with a mutex, only `T: Send` is needed, because the value is handed to one
// thread at a time.
unsafe impl<T: Send, L: Sync> Sync for LockCell<T, L> {}

impl<T> LockCell<T> {
  /// Puts `value` behind `lock`, under `name`, which a re-entry panic shows.
  pub(crate) fn new(lock: Box<dyn RawLock>, name: &'static str, value: T) -> Self {
    Self { lock: RecordedLock::new(lock, name), value: UnsafeCell::new(value) }
  }
}

impl<T> StaticLockCell<T> {
  /// Puts `value` behind a spin lock in a `static`, under `name`, which a
  /// re-entry panic shows.
  pub(crate) const fn new_static(name: &'static str, value: T) -> Self {
    Self { lock: RecordedLock::new(SpinRawLock::new(), name), value: UnsafeCell::new(value) }
  }
}

impl<T, L: LockStorage> LockCell<T, L> {
  /// Runs `f` on the value while holding the lock, and returns what it returns.
  ///
  /// Calling `with` on the same cell from inside `f` panics when the
  /// execution host names the caller's context, and never returns when it
  /// does not: the lock is not re-entrant. Another context waits until the
  /// section ends.
  #[track_caller]
  pub(crate) fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
    let (context, place) = (OwnerRecord::caller(), Location::caller());
    match self.lock.try_acquire(context, place) {
      // SAFETY: `_acquired` holds the lock, so no other context reaches the
      // value and no other reference to it exists until `f` has ended.
      | Ok(_acquired) => f(unsafe { &mut *self.value.get() }),
      | Err(refusal) => self.with_section(refusal, context, place, f),
    }
  }

  /// Runs `f` on the value in a closed section of the lock, for which it
  /// waits when the lock is held.
  #[cold]
  #[inline(never)]
  fn with_section<R>(
    &self,
    refusal: AcquireRefusal,
    context: Option<usize>,
    place: Place,
    f: impl FnOnce(&mut T) -> R,
  ) -> R {
    let mut f = Some(f);
    let mut result = None;
    let value = self.value.get();
    self.lock.run_section(refusal, context, place, &mut || {
      let f = f.take().expect("RawLock::lock runs the section only once");
      // SAFETY: the lock is held, so no other section of this cell runs and
      // no other reference to the value exists until the section ends.
      result = Some(f(unsafe { &mut *value }));
    });
    result.expect("RawLock::lock runs the section")
  }

  /// Runs `f` on the value and returns what it returns when the lock is
  /// free now, and returns `None` at once, without running `f`, when any
  /// context holds it, the caller's own included.
  #[track_caller]
  pub(crate) fn try_with<R>(&self, f: impl FnOnce(&mut T) -> R) -> Option<R> {
    let (context, place) = (OwnerRecord::caller(), Location::caller());
    match self.lock.try_acquire(context, place) {
      // SAFETY: `_acquired` holds the lock, so no other context reaches the
      // value and no other reference to it exists until `f` has ended.
      | Ok(_acquired) => return Some(f(unsafe { &mut *self.value.get() })),
      | Err(AcquireRefusal::Held) => return None,
      | Err(AcquireRefusal::SectionsOnly) => {},
    }
    let mut f = Some(f);
    let mut result = None;
    let value = self.value.get();
    self.lock.try_section(context, place, &mut || {
      let f = f.take().expect("RawLock::try_lock runs the section at most once");
      // SAFETY: the lock is held, so no other section of this cell runs and
      // no other reference to the value exists until the section ends.
      result = Some(f(unsafe { &mut *value }));
    });
    result
  }
}
