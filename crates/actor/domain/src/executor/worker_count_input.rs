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

//! What the settings of a dispatcher ask of an executor with a fixed number of
//! workers.

/// The sizes that a dispatcher asks for, consulted by
/// [`WorkerCountDecision`](super::WorkerCountDecision).
///
/// A size that the settings do not ask for is `None`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct WorkerCountInput {
  /// The most workers that any settings get.
  pub limit: usize,
  /// The workers of an executor whose settings ask for no size. A size of 0 counts
  /// as 1.
  pub own_size: usize,
  /// The threads of a `fork-join-executor` or `affinity-pool-executor`.
  pub parallelism: Option<usize>,
  /// The core threads of a `thread-pool-executor`.
  pub core_pool_size: Option<usize>,
  /// The most threads of a `thread-pool-executor`. A number below the core counts
  /// as the core.
  pub max_pool_size: Option<usize>,
}
