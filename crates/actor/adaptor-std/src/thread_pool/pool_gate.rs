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

//! What a [`ForkJoinExecutor`](super::ForkJoinExecutor) shows to those who do
//! not hold its lock.

use std::sync::atomic::{AtomicU64, Ordering};

use super::fork_join_decision::{pack, unpack, PoolView};

#[cfg(test)]
#[path = "pool_gate_test.rs"]
mod tests;

/// The [`PoolView`] of a pool in one word, written only under the pool's lock.
#[repr(align(128))]
pub(super) struct PoolGate(AtomicU64);

impl PoolGate {
  pub(super) const fn new(view: &PoolView) -> Self {
    Self(AtomicU64::new(pack(view)))
  }

  /// Shows `view`. The caller holds the pool's lock.
  pub(super) fn publish(&self, view: &PoolView) {
    self.0.store(pack(view), Ordering::Relaxed);
  }

  /// Adds to what is shown that a worker goes through the queues. The caller
  /// holds the pool's lock. The rest stays as it was before the caller took it:
  /// a worker that has just woken may find no task, so it is not active yet.
  pub(super) fn note_look(&self) {
    self.publish(&PoolView { looking: true, ..self.view() });
  }

  pub(super) fn view(&self) -> PoolView {
    unpack(self.0.load(Ordering::Relaxed))
  }
}
