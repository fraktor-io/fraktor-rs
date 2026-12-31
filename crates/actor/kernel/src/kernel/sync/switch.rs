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

//! An atomic switch that can be either on or off, as in
//! `org.apache.pekko.util.Switch`.

mod locked_switch;
mod revert_guard;
pub use locked_switch::LockedSwitch;

use core::panic::{RefUnwindSafe, UnwindSafe};

use fraktor_actor_port::sync::LockFactory;
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::sync::{ReentrantCell, SpinLockFactory};
use revert_guard::RevertGuard;

#[cfg(test)]
#[path = "switch_test.rs"]
mod tests;

/// An atomic switch that can be either on or off.
///
/// Mirrors `org.apache.pekko.util.Switch` (in the original's
/// `LockUtil.scala`): the state is an `AtomicBoolean`, and the operations
/// the original marks as locking synchronize on the switch itself. The
/// port keeps the state in the single `AtomicBool` and synchronizes on a
/// monitor of its own, so the immediate operations (`is_on`, `if_on`, and
/// the other `if` forms) never take it.
///
/// As with the original's monitor, an action, a `fold` branch, or the code
/// of [`Switch::locked`] may call a locking operation of the same switch:
/// the context running it holds the monitor already and enters again,
/// while another context waits until the outermost operation returns. On a
/// host that cannot name the caller's context (`ExecutionHost::context_id`
/// returns `None`, as on the `no_std` host), such a call cannot be told
/// from one by another context and never returns; the [`LockedSwitch`]
/// window that `locked` hands to its closure changes the state without
/// entering the monitor again, on every host.
pub struct Switch {
  on: AtomicBool,
  monitor: ReentrantCell<()>,
}

// A panic leaves nothing half done in a switch: its state is one atomic, which
// the revert guard puts back, and a section that unwinds leaves the monitor.
impl UnwindSafe for Switch {}
impl RefUnwindSafe for Switch {}

impl Switch {
  /// Creates a switch that starts on if `start_as_on` is true, and off
  /// otherwise.
  pub fn new(start_as_on: bool) -> Self {
    Self::with_lock_factory(start_as_on, &SpinLockFactory)
  }

  /// Creates a switch as [`Switch::new`] does, whose monitor keeps its
  /// record of who holds it behind a lock of `locks` and not behind the
  /// kernel's spin lock.
  pub fn with_lock_factory(start_as_on: bool, locks: &dyn LockFactory) -> Self {
    Self { on: AtomicBool::new(start_as_on), monitor: ReentrantCell::by_name(locks.new_lock(), "Switch::monitor", ()) }
  }

  // The original's `synchronized` on the switch itself.
  fn synchronized<R>(&self, section: impl FnOnce() -> R) -> R {
    let _entered = self.monitor.enter();
    section()
  }

  /// Returns whether the switch is immediately on (no locking).
  pub fn is_on(&self) -> bool {
    self.on.load(Ordering::SeqCst)
  }

  /// Returns whether the switch is immediately off (no locking).
  pub fn is_off(&self) -> bool {
    !self.is_on()
  }

  /// Switches the switch on if it is off, under the monitor. Returns
  /// whether the state changed.
  pub fn switch_on(&self) -> bool {
    self.synchronized(|| self.on.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok())
  }

  /// Switches the switch off if it is on, under the monitor. Returns
  /// whether the state changed.
  pub fn switch_off(&self) -> bool {
    self.synchronized(|| self.on.compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst).is_ok())
  }

  /// Switches the switch on and runs `action` under the monitor, if it was
  /// off. Returns `Ok(true)` if the state changed and the action ran,
  /// `Ok(false)` if the switch was already on (the action does not run).
  ///
  /// If the action returns `Err` or panics, the state is reverted to off
  /// while the monitor is still held, as the original reverts on any
  /// `Throwable`.
  ///
  /// # Errors
  ///
  /// Returns the error of `action`, after the state is reverted.
  pub fn switch_on_with<E>(&self, action: impl FnOnce() -> Result<(), E>) -> Result<bool, E> {
    self.synchronized(|| self.transcend(false, action))
  }

  /// Switches the switch off and runs `action` under the monitor, if it
  /// was on. The mirror of [`Switch::switch_on_with`].
  ///
  /// # Errors
  ///
  /// Returns the error of `action`, after the state is reverted.
  pub fn switch_off_with<E>(&self, action: impl FnOnce() -> Result<(), E>) -> Result<bool, E> {
    self.synchronized(|| self.transcend(true, action))
  }

  // The original's `transcend`: flip the state with a CAS, run the action,
  // and let the revert guard (created inside the caller's monitor section,
  // so it drops before the section ends) put the state back unless the
  // action succeeded.
  fn transcend<E>(&self, from: bool, action: impl FnOnce() -> Result<(), E>) -> Result<bool, E> {
    if self.on.compare_exchange(from, !from, Ordering::SeqCst, Ordering::SeqCst).is_err() {
      return Ok(false);
    }
    let mut guard = RevertGuard::new(&self.on, from);
    action()?;
    guard.defuse();
    Ok(true)
  }

  /// Runs `action` and returns whether it ran, if the switch is
  /// immediately on (no locking).
  pub fn if_on(&self, action: impl FnOnce()) -> bool {
    if self.is_on() {
      action();
      true
    } else {
      false
    }
  }

  /// Runs `action` and returns whether it ran, if the switch is
  /// immediately off (no locking).
  pub fn if_off(&self, action: impl FnOnce()) -> bool {
    if self.is_off() {
      action();
      true
    } else {
      false
    }
  }

  /// Runs `action` and returns its value, if the switch is immediately on
  /// (no locking).
  pub fn if_on_yield<T>(&self, action: impl FnOnce() -> T) -> Option<T> {
    if self.is_on() {
      Some(action())
    } else {
      None
    }
  }

  /// Runs `action` and returns its value, if the switch is immediately
  /// off (no locking).
  pub fn if_off_yield<T>(&self, action: impl FnOnce() -> T) -> Option<T> {
    if self.is_off() {
      Some(action())
    } else {
      None
    }
  }

  /// Runs `action` under the monitor and returns whether it ran, if the
  /// switch is on.
  pub fn while_on(&self, action: impl FnOnce()) -> bool {
    self.while_on_yield(action).is_some()
  }

  /// Runs `action` under the monitor and returns whether it ran, if the
  /// switch is off.
  pub fn while_off(&self, action: impl FnOnce()) -> bool {
    self.while_off_yield(action).is_some()
  }

  /// Runs `action` under the monitor and returns its value, if the switch
  /// is on.
  pub fn while_on_yield<T>(&self, action: impl FnOnce() -> T) -> Option<T> {
    self.synchronized(|| self.if_on_yield(action))
  }

  /// Runs `action` under the monitor and returns its value, if the switch
  /// is off.
  pub fn while_off_yield<T>(&self, action: impl FnOnce() -> T) -> Option<T> {
    self.synchronized(|| self.if_off_yield(action))
  }

  /// Runs `on` or `off` under the monitor, depending on the state, and
  /// returns its value.
  pub fn fold<T>(&self, on: impl FnOnce() -> T, off: impl FnOnce() -> T) -> T {
    self.synchronized(|| if self.is_on() { on() } else { off() })
  }

  /// Runs `code` while holding this switch's monitor, protected from
  /// concurrent modification of the switch status, and returns its value.
  ///
  /// `code` may call the switch's own operations, as in the original. It
  /// also receives a [`LockedSwitch`] window that reads and changes the
  /// state without entering the monitor again, which is the way to do so
  /// on a host that cannot name the caller's context.
  pub fn locked<T>(&self, code: impl FnOnce(&LockedSwitch<'_>) -> T) -> T {
    self.synchronized(|| code(&LockedSwitch::new(self)))
  }

  // The state cell, for the locked window.
  fn state(&self) -> &AtomicBool {
    &self.on
  }

  // Whether some context holds the monitor, for the locked window.
  fn is_held(&self) -> bool {
    self.monitor.is_held()
  }
}
