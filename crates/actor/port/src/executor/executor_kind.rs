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

//! The executor kind selected by a dispatcher configuration section.

/// The executor kind of a dispatcher section (`executor` in Pekko's
/// `reference.conf` and `Dispatchers.scala:218-232`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ExecutorKind {
  /// Mirrors `executor = "default-executor"` (falls back to `fork-join-executor`).
  Default,
  /// Mirrors `executor = "fork-join-executor"`.
  ForkJoin,
  /// Mirrors `executor = "thread-pool-executor"`.
  ThreadPool,
  /// Mirrors `executor = "affinity-pool-executor"` (`AbstractDispatcher.scala:423-424`).
  AffinityPool,
}
