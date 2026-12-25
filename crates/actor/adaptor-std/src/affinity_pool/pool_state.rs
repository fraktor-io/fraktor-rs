// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Lifecycle states of [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

/// Lifecycle state of an affinity pool, mirroring `AffinityPool.PoolState`
/// (`AffinityPool.scala:38-49`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(super) enum PoolState {
  /// Waiting to be initialized.
  Uninitialized = 0,
  /// Currently spawning initial worker threads.
  Initializing = 1,
  /// Accepts new tasks and processes queued tasks.
  Running = 2,
  /// Rejects new tasks, drains queued tasks.
  ShuttingDown = 3,
  /// Rejects new tasks, stops draining queued tasks.
  ShutDown = 4,
  /// All worker threads have exited.
  Terminated = 5,
}

impl PoolState {
  /// Converts an atomic byte representation back into a [`PoolState`].
  pub(super) const fn from_u8(value: u8) -> Self {
    match value {
      | 0 => Self::Uninitialized,
      | 1 => Self::Initializing,
      | 2 => Self::Running,
      | 3 => Self::ShuttingDown,
      | 4 => Self::ShutDown,
      | _ => Self::Terminated,
    }
  }

  /// Returns whether the pool accepts new tasks (`AffinityPool.scala:206`).
  pub(super) const fn accepts_tasks(self) -> bool {
    (self as u8) < (Self::ShuttingDown as u8)
  }

  /// Returns whether `isShutdown` is true (`AffinityPool.scala:255`).
  pub(super) const fn is_shutdown(self) -> bool {
    (self as u8) >= (Self::ShutDown as u8)
  }

  /// Returns whether `isTerminated` is true (`AffinityPool.scala:257`).
  pub(super) const fn is_terminated(self) -> bool {
    matches!(self, Self::Terminated)
  }
}
