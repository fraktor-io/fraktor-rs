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

//! Domain-level classification of a dispatcher's kind for pure registration
//! and lookup judgments (`Dispatchers.scala:270`, #1566).

/// Pure domain mirror of `DispatcherKind` used by
/// [`DefaultDispatcherPolicy`](super::DefaultDispatcherPolicy).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum DispatcherKindTag {
  /// Default dispatcher kind.
  Default,
  /// Fork-join / shared pool dispatcher kind.
  ForkJoin,
  /// Pinned dispatcher kind (one dedicated executor per actor).
  Pinned,
  /// Balancing dispatcher kind.
  Balancing,
  /// Hand-driven manual dispatcher kind.
  Manual,
  /// Calling-thread dispatcher kind.
  CallingThread,
}
