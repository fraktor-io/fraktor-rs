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

//! Default rejection handler for [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

use fraktor_actor_port::{RejectedExecution, Runnable};

use super::rejection_handler::RejectionHandler;

/// Default [`RejectionHandler`] that rejects overflowed or post-shutdown tasks
/// with [`RejectedExecution`].
///
/// Mirrors Pekko v2.0.0's `ThrowOnOverflowRejectionHandler`
/// (`AffinityPool.scala:405-410`, `reference.conf:427`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThrowOnOverflowRejectionHandler;

impl ThrowOnOverflowRejectionHandler {
  /// Creates a new `ThrowOnOverflowRejectionHandler`.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl RejectionHandler for ThrowOnOverflowRejectionHandler {
  fn reject(&self, task: Runnable) -> Result<(), RejectedExecution> {
    Err(RejectedExecution::new(task))
  }
}
