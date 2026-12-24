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

//! The `fixed-pool-size` of a `thread-pool-executor`.

/// `thread-pool-executor.fixed-pool-size` of a dispatcher configuration section
/// (`reference.conf:545`, `AbstractDispatcher.scala:582-593`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FixedPoolSize {
  /// Mirrors `off`: the number of threads comes from the `core-pool-size` keys,
  /// also when the section falls back to one with a number.
  Off,
  /// The number of threads. As in Pekko, a pool of 0 threads is refused when the
  /// dispatcher first needs its executor.
  Threads(usize),
}
