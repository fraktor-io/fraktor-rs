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

//! A monitor that the context holding it can enter again, as a JVM monitor.

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::OwnerRecord;

#[cfg(test)]
#[path = "reentrant_monitor_test.rs"]
mod tests;

/// A monitor that one execution context holds at a time, and that the
/// context holding it can enter again further in on its call stack.
///
/// Pekko synchronizes on objects whose sections call code the caller
/// passes (`synchronized` in `Switch`, for one). The JVM monitor is
/// reentrant, so that code may enter the same monitor again. The kernel's
/// locks are not, so a section that calls such code holds this monitor
/// instead: no lock guard is alive while the section runs, and another
/// context waits until the section ends.
///
/// The execution host names the caller's context
/// (`ExecutionHost::context_id`). A host that cannot tell contexts apart,
/// as the `no_std` host that names none, gives the monitor no way to tell
/// an entry from the holder from one by another context: such an entry
/// waits for the monitor to be free, so entering again from inside a
/// section never returns there. It waits by spinning, as the kernel's spin
/// lock does.
use core::hint;
pub(crate) struct ReentrantMonitor {
  held: AtomicBool,
  pub(super) owner: OwnerRecord,
  depth: AtomicUsize,
}

/// Leaves the monitor when the section that entered it returns or unwinds.
struct Exit<'a> {
  monitor: &'a ReentrantMonitor,
}

impl Drop for Exit<'_> {
  fn drop(&mut self) {
    self.monitor.exit();
  }
}

impl ReentrantMonitor {
  /// Returns a free monitor.
  pub(crate) const fn new() -> Self {
    Self { held: AtomicBool::new(false), owner: OwnerRecord::new(), depth: AtomicUsize::new(0) }
  }

  /// Runs `section` while the caller's context holds the monitor, and
  /// returns its value. A context that already holds it enters again at
  /// once; another waits until the monitor is free.
  pub(crate) fn enter<R>(&self, section: impl FnOnce() -> R) -> R {
    let _exit = self.acquire();
    section()
  }

  /// Returns whether some context holds the monitor.
  pub(crate) fn is_held(&self) -> bool {
    self.held.load(Ordering::Acquire)
  }

  fn acquire(&self) -> Exit<'_> {
    let context = OwnerRecord::caller();
    if self.owner.is_held_by(context) {
      self.depth.fetch_add(1, Ordering::Relaxed);
      return Exit { monitor: self };
    }
    while self.held.compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed).is_err() {
      hint::spin_loop();
    }
    self.owner.record(context);
    Exit { monitor: self }
  }

  fn exit(&self) {
    if self.depth.load(Ordering::Relaxed) > 0 {
      self.depth.fetch_sub(1, Ordering::Relaxed);
      return;
    }
    self.owner.clear();
    self.held.store(false, Ordering::Release);
  }
}
