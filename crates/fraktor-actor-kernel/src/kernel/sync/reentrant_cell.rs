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

//! A cell whose lock the holder can take again, and whose value the holder
//! borrows for one call at a time.

use alloc::boxed::Box;
use core::{
  cell::UnsafeCell,
  hint,
  marker::PhantomData,
  ops::{Deref, DerefMut},
};

use fraktor_actor_port::sync::RawLock;
use portable_atomic::{AtomicBool, Ordering};

use super::{LockCell, OwnerRecord};

#[cfg(test)]
#[path = "reentrant_cell_test.rs"]
mod tests;

/// A value behind a lock that the execution context holding it can take
/// again, as Java's `ReentrantLock` (#1767).
///
/// The [`LockCell`] inside holds only who holds the lock and how many times;
/// it moves those numbers and runs nothing else (invariant I16). The value
/// lives outside it, and the holder reaches it through
/// [`Entered::borrow`], one borrow at a time: a borrow taken while another
/// lives panics, because the two would alias. The holder calls other code
/// (a drain target, a condition) between borrows, and that code may enter
/// again and borrow.
///
/// A context the host does not name cannot be told from another, so it
/// cannot enter again: it waits for itself.
///
/// This module is the only place that reaches the value without the
/// compiler's borrow check; every `unsafe` block says why it holds.
use core::mem;
pub(crate) struct ReentrantCell<T> {
  holder: LockCell<Holder>,
  borrowed: AtomicBool,
  value: UnsafeCell<T>,
}

/// Who holds the lock (`Some(context)`; `Some(None)` for a context the host
/// does not name) and how many times.
struct Holder {
  context: Option<Option<usize>>,
  depth: usize,
}

// SAFETY: the value moves with the cell, so the cell may move to another
// thread when the value may.
unsafe impl<T: Send> Send for ReentrantCell<T> {}

// SAFETY: a shared cell reaches the value only in `Entered::borrow`. An
// `Entered` exists only for the context that holds the lock (`enter` and
// `Suspended::take_back` record it in `holder` before they hand one out), so
// no two threads borrow at once, and the `borrowed` flag lets one borrow live
// at a time inside the holding context. The value is thus reached by one
// thread at a time and handed between threads through the lock, which needs
// `T: Send` and not `T: Sync`, as for a mutex.
unsafe impl<T: Send> Sync for ReentrantCell<T> {}

impl<T> ReentrantCell<T> {
  /// Puts `value` behind `lock`, under `name`, which a re-entry panic of the
  /// inner cell shows.
  pub(crate) fn new(lock: Box<dyn RawLock>, name: &'static str, value: T) -> Self {
    Self {
      holder: LockCell::new(lock, name, Holder { context: None, depth: 0 }),
      borrowed: AtomicBool::new(false),
      value: UnsafeCell::new(value),
    }
  }

  /// Takes the lock once more: at once when the caller's context holds it,
  /// else when the lock is free.
  pub(crate) fn enter(&self) -> Entered<'_, T> {
    self.take(1);
    Entered { cell: self, on_this_thread: PhantomData }
  }

  /// Takes the lock `levels` times for the caller's context, waiting while
  /// another context holds it.
  fn take(&self, levels: usize) {
    let context = OwnerRecord::caller();
    while !self.try_take(levels, context) {
      hint::spin_loop();
    }
  }

  /// Takes the lock `levels` times for `context` when it is free or held by
  /// that same context, and returns whether it did. A context the host does
  /// not name (`None`) is never the same as the holder.
  fn try_take(&self, levels: usize, context: Option<usize>) -> bool {
    self.holder.with(|holder| match holder.context {
      | None => {
        *holder = Holder { context: Some(context), depth: levels };
        true
      },
      | Some(Some(held)) if context == Some(held) => {
        holder.depth += levels;
        true
      },
      | Some(_) => false,
    })
  }

  /// Gives back one level of the lock, and frees it at the last.
  ///
  /// # Panics
  ///
  /// Panics when the caller's context does not hold the lock: a level
  /// suspended or given back already is given back again, which would take
  /// a level from another holder.
  fn leave(&self) {
    let context = OwnerRecord::caller();
    let held = self.holder.with(|holder| {
      let mine = match holder.context {
        | Some(Some(owner)) => context == Some(owner),
        | Some(None) => context.is_none(),
        | None => false,
      };
      let held = mine && holder.depth > 0;
      if held {
        holder.depth -= 1;
        if holder.depth == 0 {
          holder.context = None;
        }
      }
      held
    });
    assert!(held, "a level of a re-entrant cell given back by a context that does not hold it");
  }

  /// Frees the lock at every level and returns how many there were.
  fn leave_all(&self) -> usize {
    self.holder.with(|holder| {
      let levels = holder.depth;
      *holder = Holder { context: None, depth: 0 };
      levels
    })
  }
}

/// One level of the lock that the caller's context holds; dropping it gives
/// the level back.
pub(crate) struct Entered<'a, T> {
  cell: &'a ReentrantCell<T>,
  // A level belongs to the context that took it: the guard stays on its
  // thread.
  on_this_thread: PhantomData<*const ()>,
}

impl<'a, T> Entered<'a, T> {
  /// Borrows the value until the returned borrow drops.
  ///
  /// # Panics
  ///
  /// Panics when a borrow of this cell still lives: the code that runs
  /// inside a borrow (the value's own methods) entered the cell again.
  pub(crate) fn borrow(&self) -> Borrowed<'_, T> {
    assert!(!self.cell.borrowed.swap(true, Ordering::Acquire), "re-entrant use from inside a borrow of the same cell");
    // SAFETY: this context holds the lock (an `Entered` exists), so no other
    // thread reaches the value, and the flag just set says no other borrow
    // lives in this context. The borrow ends, and the flag drops, before the
    // `Entered` it borrows from can drop or be suspended.
    let value = unsafe { &mut *self.cell.value.get() };
    Borrowed { flag: &self.cell.borrowed, value }
  }

  /// Frees the lock at every level, as Java's `Condition.await` does before
  /// it waits, until [`Suspended::resume`] takes it back.
  pub(crate) fn suspend(self) -> Suspended<'a, T> {
    let cell = self.cell;
    mem::forget(self);
    Suspended { cell, levels: cell.leave_all(), on_this_thread: PhantomData }
  }
}

impl<T> Drop for Entered<'_, T> {
  fn drop(&mut self) {
    self.cell.leave();
  }
}

/// The lock freed by [`Entered::suspend`], with the levels to take back.
/// Dropping it without [`resume`](Self::resume), as when the wait unwinds,
/// still takes the levels of the enclosing calls back, so that they give
/// back only what they hold.
pub(crate) struct Suspended<'a, T> {
  cell: &'a ReentrantCell<T>,
  levels: usize,
  on_this_thread: PhantomData<*const ()>,
}

impl<'a, T> Suspended<'a, T> {
  /// Takes the lock back at every level it had.
  pub(crate) fn resume(self) -> Entered<'a, T> {
    let cell = self.cell;
    let levels = self.levels;
    mem::forget(self);
    cell.take(levels);
    Entered { cell, on_this_thread: PhantomData }
  }
}

impl<T> Drop for Suspended<'_, T> {
  fn drop(&mut self) {
    // The suspended level itself has no `Entered` left to give it back.
    if self.levels > 1 {
      self.cell.take(self.levels - 1);
    }
  }
}

/// A borrow of the value, alone in its cell until it drops.
pub(crate) struct Borrowed<'b, T> {
  flag: &'b AtomicBool,
  value: &'b mut T,
}

impl<T> Deref for Borrowed<'_, T> {
  type Target = T;

  fn deref(&self) -> &T {
    self.value
  }
}

impl<T> DerefMut for Borrowed<'_, T> {
  fn deref_mut(&mut self) -> &mut T {
    self.value
  }
}

impl<T> Drop for Borrowed<'_, T> {
  fn drop(&mut self) {
    self.flag.store(false, Ordering::Release);
  }
}
