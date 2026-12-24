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

//! Per-actor `CallingThreadDispatcher` lock (`ctdLock`, #1224, #2224).

use fraktor_actor_kernel_domain::executor::CallingThreadLockDecision;
use portable_atomic::{AtomicUsize, Ordering};

/// Sentinel stored when no thread holds this actor's `ctdLock`.
const NO_CTD_OWNER: usize = usize::MAX;

/// Per-actor mutual exclusion lock for `CallingThreadDispatcher`
/// (`CallingThreadDispatcher.scala:310-336`), driven by the Lean-proved
/// [`CallingThreadLockDecision`].
pub(crate) struct CallingThreadLock {
  owner: AtomicUsize,
}

impl CallingThreadLock {
  /// Creates an unlocked per-actor `ctdLock`.
  pub(crate) const fn new() -> Self {
    Self { owner: AtomicUsize::new(NO_CTD_OWNER) }
  }

  /// Evaluates the pure `CallingThreadLockDecision` for `current_context`.
  pub(crate) fn decision(&self, current_context: usize, has_work: bool) -> CallingThreadLockDecision {
    let owner = self.owner.load(Ordering::Acquire);
    CallingThreadLockDecision::decide(owner == current_context, owner == NO_CTD_OWNER, has_work)
  }

  /// Attempts to acquire this actor's `ctdLock` for `current_context`.
  pub(crate) fn try_acquire(&self, current_context: usize) -> bool {
    self.owner.compare_exchange(NO_CTD_OWNER, current_context, Ordering::AcqRel, Ordering::Acquire).is_ok()
  }

  /// Returns whether `current_context` currently holds this actor's `ctdLock`.
  pub(crate) fn is_held_by(&self, current_context: usize) -> bool {
    self.owner.load(Ordering::Acquire) == current_context
  }

  /// Returns whether a context other than `current_context` holds this actor's
  /// `ctdLock`.
  pub(crate) fn is_held_by_other(&self, current_context: usize) -> bool {
    let owner = self.owner.load(Ordering::Acquire);
    owner != NO_CTD_OWNER && owner != current_context
  }

  /// Releases this actor's `ctdLock` held by `current_context`.
  pub(crate) fn release(&self, current_context: usize) {
    if self.owner.compare_exchange(current_context, NO_CTD_OWNER, Ordering::Release, Ordering::Relaxed).is_err() {
      debug_assert!(false, "CallingThreadLock::release called by non-owner");
    }
  }
}
