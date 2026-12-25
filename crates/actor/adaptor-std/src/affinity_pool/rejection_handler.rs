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

//! Rejection handling for [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

use fraktor_actor_port::{RejectedExecution, Runnable};

/// Handles a task rejected by [`AffinityPoolExecutor`](super::AffinityPoolExecutor)
/// due to per-worker queue overflow or pool shutdown.
///
/// Mirrors Pekko v2.0.0's `org.apache.pekko.dispatch.affinity.RejectionHandler`
/// (`AffinityPool.scala:385-387`).
pub trait RejectionHandler: Send + Sync {
  /// Handles a rejected `task`.
  ///
  /// # Errors
  ///
  /// Returns [`RejectedExecution`] when the handler rejects the task back to
  /// the caller (as [`ThrowOnOverflowRejectionHandler`](super::ThrowOnOverflowRejectionHandler) does).
  fn reject(&self, task: Runnable) -> Result<(), RejectedExecution>;
}
