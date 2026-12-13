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

//! An atomic wrapper around a swappable [`Cancellable`] handle.

use portable_atomic::{AtomicBool, Ordering};

use super::Cancellable;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "atomic_cancellable_test.rs"]
mod tests;

use core::mem;
struct SlotState {
  current: Option<Arc<dyn Cancellable>>,
  swapped: bool,
}

/// A [`Cancellable`] whose inner handle can be swapped atomically for repeated
/// scheduling.
///
/// Mirrors `org.apache.pekko.actor.AtomicCancellable`. Calling [`cancel`]
/// transitions the wrapper once from active to cancelled, forwards cancellation
/// to the current inner handle outside the lock, and returns the inner handle's
/// cancellation result (or `false` if already cancelled). Any [`swap`] after
/// cancellation immediately cancels the incoming handle.
///
/// [`cancel`]: Cancellable::cancel
/// [`swap`]: Self::swap
pub struct AtomicCancellable {
  slot: LockCell<SlotState>,
  cancelled: AtomicBool,
}

impl AtomicCancellable {
  /// Creates an active wrapper holding `initial`.
  pub fn new(initial: Arc<dyn Cancellable>) -> Self {
    let slot = SlotState { current: Some(initial), swapped: false };
    Self {
      slot: LockCell::new(SpinLockFactory.new_lock(), "AtomicCancellable::slot", slot),
      cancelled: AtomicBool::new(false),
    }
  }

  /// Replaces the active inner handle with `next`, or immediately cancels
  /// `next` if this wrapper has already been cancelled.
  pub fn swap(&self, next: Arc<dyn Cancellable>) {
    let (replaced, cancel_incoming) = self.slot.with(|guard| {
      if let Some(current) = guard.current.as_mut() {
        let replaced = mem::replace(current, next);
        guard.swapped = true;
        (Some(replaced), None)
      } else {
        (None, Some(next))
      }
    });
    drop(replaced);
    if let Some(incoming) = cancel_incoming {
      incoming.cancel();
    }
  }

  /// Installs the first scheduled handle only if no subsequent iteration has
  /// already swapped in a newer handle; cancels `next` if already cancelled.
  pub(crate) fn swap_if_unswapped(&self, next: Arc<dyn Cancellable>) {
    let (replaced, cancel_incoming) = self.slot.with(|guard| match guard.current.as_mut() {
      | None => (None, Some(next)),
      | Some(current) if !guard.swapped => {
        let replaced = mem::replace(current, next);
        guard.swapped = true;
        (Some(replaced), None)
      },
      | Some(_) => (Some(next), None),
    });
    drop(replaced);
    if let Some(incoming) = cancel_incoming {
      incoming.cancel();
    }
  }
}

impl Cancellable for AtomicCancellable {
  fn cancel(&self) -> bool {
    let cancelled = &self.cancelled;
    let previous = self.slot.with(|guard| {
      let taken = guard.current.take();
      if taken.is_some() {
        cancelled.store(true, Ordering::Release);
      }
      taken
    });
    previous.is_some_and(|inner| inner.cancel())
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::Acquire)
  }
}
