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

//! Classification of a dispatcher identifier for pure resolution.

/// Classified dispatcher identifier, mirroring Pekko v2.0.0's built-in
/// dispatcher constants (`Dispatchers.scala:65-77`) and `Deploy` sentinels
/// (`Deployer.scala:32-36`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum DispatcherRef {
  /// No dispatcher was given (`""` / `Deploy.NoDispatcherGiven`).
  NotGiven,
  /// Inherit the parent actor's dispatcher (`".."` / `Deploy.DispatcherSameAsParent`).
  SameAsParent,
  /// Built-in default dispatcher (`pekko.actor.default-dispatcher`).
  Default,
  /// Built-in internal dispatcher (`pekko.actor.internal-dispatcher`).
  Internal,
  /// Built-in default blocking I/O dispatcher (`pekko.actor.default-blocking-io-dispatcher`).
  BlockingIo,
  /// A user-defined dispatcher identifier.
  Custom,
}
