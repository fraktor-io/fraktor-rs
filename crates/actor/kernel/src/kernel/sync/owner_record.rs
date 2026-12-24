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

//! Which execution context holds a lock or a monitor.

use fraktor_actor_port::execution_context_id;
use portable_atomic::{AtomicUsize, Ordering};

/// The record while no context the execution host names holds the lock. A
/// host that names a context with this value is treated as one that cannot
/// tell contexts apart.
const NO_OWNER: usize = usize::MAX;

/// The execution context that holds a lock, recorded by the holder itself.
///
/// Only a context writes its own name, and it clears the record before it
/// releases the lock, so a context that reads its own name here holds the
/// lock further out on its call stack. Another context may read a stale name
/// or no name, never its own. `GatedExecutor::is_held_by` (#688) rests on the
/// same argument. A `LockCell` panics on a match (#1294).
pub(crate) struct OwnerRecord {
  owner: AtomicUsize,
}

/// Keeps a context recorded as the holder, and clears the record when the
/// section that took the lock returns or unwinds.
pub(crate) struct OwnerMark<'a> {
  record: &'a OwnerRecord,
}

impl Drop for OwnerMark<'_> {
  fn drop(&mut self) {
    self.record.clear();
  }
}

impl OwnerRecord {
  /// Returns a record that names no holder.
  pub(crate) const fn new() -> Self {
    Self { owner: AtomicUsize::new(NO_OWNER) }
  }

  /// Returns the caller's execution context, as the execution host names
  /// it, or `None` when the host cannot tell contexts apart.
  pub(crate) fn caller() -> Option<usize> {
    Self::named(execution_context_id())
  }

  /// Returns `context`, or `None` when it is the number that names no
  /// context (`ExecutionHost::context_id`).
  pub(crate) fn named(context: Option<usize>) -> Option<usize> {
    context.filter(|context| *context != NO_OWNER)
  }

  /// Returns whether `context` holds the lock further out on its call
  /// stack. No context, `None`, never does.
  pub(crate) fn is_held_by(&self, context: Option<usize>) -> bool {
    context.is_some_and(|context| self.owner.load(Ordering::Acquire) == context)
  }

  /// Records `context` as the holder of the lock it just took. `None`
  /// records no holder.
  pub(crate) fn record(&self, context: Option<usize>) {
    self.owner.store(context.unwrap_or(NO_OWNER), Ordering::Release);
  }

  /// Records `context` as the holder of the lock it just took, until the
  /// returned mark drops.
  pub(crate) fn mark(&self, context: Option<usize>) -> OwnerMark<'_> {
    self.record(context);
    OwnerMark { record: self }
  }

  /// Clears the record, before the holder releases the lock.
  pub(crate) fn clear(&self) {
    self.owner.store(NO_OWNER, Ordering::Release);
  }
}
