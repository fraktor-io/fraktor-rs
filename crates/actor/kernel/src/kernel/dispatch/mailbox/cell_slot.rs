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

//! Lock-free atomic slot that holds an actor's cell while no run owns it.

use alloc::boxed::Box;
use core::hint;
use core::marker::PhantomData;
use core::mem::{self, ManuallyDrop};
use core::ptr::{self, NonNull};

use portable_atomic::{AtomicPtr, Ordering};

use crate::kernel::dispatch::mailbox::AcquireCell;

#[cfg(test)]
#[path = "cell_slot_test.rs"]
mod tests;

/// Sentinel address marking a permanently closed slot. Never dereferenced.
static CLOSED_MARK: u8 = 0;
/// Sentinel address marking a slot temporarily borrowed for a brief field read
/// or pre-start mutation. Never dereferenced.
static BORROWED_MARK: u8 = 0;
/// Sentinel address standing in for a parked zero-sized cell, whose `Box`
/// pointer would otherwise be a small alignment integer. Never dereferenced.
static ZST_PRESENT_MARK: u8 = 0;

fn empty_ptr<C>() -> *mut C {
  ptr::null_mut()
}

fn closed_ptr<C>() -> *mut C {
  (&raw const CLOSED_MARK).cast::<C>().cast_mut()
}

fn borrowed_ptr<C>() -> *mut C {
  (&raw const BORROWED_MARK).cast::<C>().cast_mut()
}

fn zst_present_ptr<C>() -> *mut C {
  (&raw const ZST_PRESENT_MARK).cast::<C>().cast_mut()
}

fn is_present<C>(ptr: *mut C) -> bool {
  !ptr.is_null() && ptr != closed_ptr() && ptr != borrowed_ptr()
}

fn into_raw<C>(cell: Box<C>) -> *mut C {
  if mem::size_of::<C>() == 0 {
    mem::forget(cell);
    zst_present_ptr()
  } else {
    Box::into_raw(cell)
  }
}

/// # Safety
///
/// `ptr` must have been produced by [`into_raw`] for `C` and not yet converted
/// back.
unsafe fn from_raw<C>(ptr: *mut C) -> Box<C> {
  if mem::size_of::<C>() == 0 {
    debug_assert_eq!(ptr, zst_present_ptr());
    // SAFETY: `C` is zero-sized and ownership was transferred by `into_raw`.
    unsafe { Box::from_raw(NonNull::<C>::dangling().as_ptr()) }
  } else {
    // SAFETY: `ptr` came from `Box::into_raw` for a non-ZST `C`.
    unsafe { Box::from_raw(ptr) }
  }
}

/// Lock-free atomic slot for one actor cell.
///
/// States encoded in the single [`AtomicPtr`]:
/// - `null`: open and empty (before installation or while a run owns the cell).
/// - `CLOSED_MARK`: permanently closed; no cell may be acquired or reinserted.
/// - `BORROWED_MARK`: temporarily borrowed for a short non-reentrant read or
///   pre-start write; a concurrent [`close`](Self::close) moves it straight to
///   `CLOSED_MARK` without waiting, and the borrower gets the cell when done.
/// - any other pointer: open and holding the boxed cell (or `ZST_PRESENT_MARK`
///   for a zero-sized `C`).
pub(crate) struct CellSlot<C> {
  slot: AtomicPtr<C>,
  _owned: PhantomData<Box<C>>,
}

// SAFETY: at most one context accesses the `Box<C>` at a time, transferring
// ownership across threads via `Acquire`/`Release` compare-exchange operations.
unsafe impl<C: Send> Send for CellSlot<C> {}

// SAFETY: same exclusive hand-off guarantee; `C` is never shared concurrently.
unsafe impl<C: Send> Sync for CellSlot<C> {}

impl<C> CellSlot<C> {
  /// Creates a slot holding `cell`, or an empty open slot when `None`.
  pub(crate) fn new(cell: Option<Box<C>>) -> Self {
    let raw = cell.map_or_else(empty_ptr, into_raw);
    Self { slot: AtomicPtr::new(raw), _owned: PhantomData }
  }

  /// Takes the parked cell for a run, distinguishing a closed slot from an
  /// empty slot (invariant I1).
  pub(crate) fn acquire(&self) -> AcquireCell<C> {
    loop {
      let current = self.slot.load(Ordering::Acquire);
      if current == closed_ptr() {
        return AcquireCell::Closed;
      }
      if current.is_null() {
        return AcquireCell::Occupied;
      }
      if current == borrowed_ptr() {
        hint::spin_loop();
        continue;
      }
      if self.slot.compare_exchange_weak(current, empty_ptr(), Ordering::AcqRel, Ordering::Acquire).is_ok() {
        // SAFETY: `current` was a present cell pointer taken exclusively by this CAS.
        return AcquireCell::Acquired(unsafe { from_raw(current) });
      }
    }
  }

  /// Returns `cell` to an empty open slot, or hands it back when the slot has
  /// closed (so the caller drops it outside any critical section).
  pub(crate) fn release(&self, cell: Box<C>) -> Option<Box<C>> {
    let raw = into_raw(cell);
    match self.slot.compare_exchange(empty_ptr(), raw, Ordering::AcqRel, Ordering::Acquire) {
      | Ok(_) => None,
      | Err(actual) => {
        if actual != closed_ptr() {
          debug_assert!(false, "the cell was put back twice");
        }
        // SAFETY: `raw` was just created by `into_raw` and was not published.
        Some(unsafe { from_raw(raw) })
      },
    }
  }

  /// Permanently closes the slot without waiting, returning any parked cell
  /// for the caller to drop.
  pub(crate) fn close(&self) -> Option<Box<C>> {
    loop {
      let current = self.slot.load(Ordering::Acquire);
      if current == closed_ptr() {
        return None;
      }
      if self.slot.compare_exchange_weak(current, closed_ptr(), Ordering::AcqRel, Ordering::Acquire).is_ok() {
        // SAFETY: if `is_present(current)`, ownership moved exclusively to this caller.
        return is_present(current).then(|| unsafe { from_raw(current) });
      }
    }
  }

  /// Returns whether a cell is currently parked (or briefly inspected) in the
  /// slot, and neither out in a run nor closed.
  pub(crate) fn has_cell(&self) -> bool {
    let current = self.slot.load(Ordering::Acquire);
    !current.is_null() && current != closed_ptr()
  }

  /// Runs `change` on the parked cell while holding a brief exclusive borrow,
  /// or returns `None` when the slot is empty or closed.
  ///
  /// If another thread closes the slot during `change`, nobody but this
  /// borrower has the cell, and `orphaned` gets it once the borrow has ended. An
  /// unwind of `change` gives the cell back in the same two ways.
  pub(crate) fn with_cell_mut<R>(
    &self,
    change: impl FnOnce(&mut C) -> R,
    mut orphaned: impl FnMut(Box<C>),
  ) -> Option<R> {
    struct ReturnBorrowed<'a, C, F: FnMut(Box<C>)> {
      slot: &'a AtomicPtr<C>,
      cell: ManuallyDrop<Box<C>>,
      orphaned: &'a mut F,
    }
    impl<C, F: FnMut(Box<C>)> Drop for ReturnBorrowed<'_, C, F> {
      fn drop(&mut self) {
        // SAFETY: `drop` runs once and `self.cell` is never read again.
        let cell = unsafe { ManuallyDrop::take(&mut self.cell) };
        let raw = into_raw(cell);
        if self.slot.compare_exchange(borrowed_ptr(), raw, Ordering::Release, Ordering::Relaxed).is_err() {
          // The slot was closed concurrently, so the closer did not get the cell.
          // SAFETY: `raw` was not stored back into `self.slot`.
          (self.orphaned)(unsafe { from_raw(raw) });
        }
      }
    }
    loop {
      let current = self.slot.load(Ordering::Acquire);
      if current.is_null() || current == closed_ptr() {
        return None;
      }
      if current == borrowed_ptr() {
        hint::spin_loop();
        continue;
      }
      if self.slot.compare_exchange_weak(current, borrowed_ptr(), Ordering::AcqRel, Ordering::Acquire).is_ok() {
        // SAFETY: `current` was a present cell pointer taken exclusively by this CAS.
        let cell = ManuallyDrop::new(unsafe { from_raw(current) });
        let mut guard = ReturnBorrowed { slot: &self.slot, cell, orphaned: &mut orphaned };
        return Some(change(&mut guard.cell));
      }
    }
  }
}

impl<C> Drop for CellSlot<C> {
  fn drop(&mut self) {
    let current = *self.slot.get_mut();
    if is_present(current) {
      // SAFETY: `&mut self` guarantees exclusive access and `current` is a live boxed cell.
      drop(unsafe { from_raw(current) });
    }
  }
}
