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

//! Pure target selection for a named dispatcher's execution context (#1750).

/// Where tasks submitted to a named dispatcher's execution context run.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ExecutionContextTarget {
  /// Run on the calling thread (`CallingThreadDispatcher.scala:248`).
  CallingThread,
  /// Use the system's default execution context.
  DefaultContext,
  /// Use the dispatcher's already-registered shared pool slot.
  ExistingSlot,
  /// Lazily create and cache a pool slot from the boundary's built-in factory.
  BuiltinFallbackSlot,
  /// Lazily create and cache a pool slot from the default executor factory.
  DefaultFallbackSlot,
  /// Create a fresh dedicated single-thread lazy executor for each lookup
  /// (`PinnedDispatcherConfigurator.dispatcher()`, `Dispatchers.scala:395-404`).
  PinnedDedicated,
  /// No executor is available for this dispatcher.
  NoExecutor,
}
