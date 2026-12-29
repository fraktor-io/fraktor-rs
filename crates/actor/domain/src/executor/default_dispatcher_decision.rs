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

//! Pure decision for where a system that a runtime hosts runs its default
//! dispatcher.

/// Where the actors of the default dispatcher run, when the setup of the system
/// registers no executor for it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DefaultDispatcherDecision {
  /// Run them at the same time, on the workers of the runtime.
  RunOnWorkers,
  /// Run them at the same time, on threads of their own that have entered the
  /// runtime.
  RunOnEnteredThreads,
}

impl DefaultDispatcherDecision {
  /// Decides by the number of workers of the runtime.
  ///
  /// Either way several actors run at the same time, as on Pekko's default
  /// dispatcher (`reference.conf:388-400, 476-486`). The workers play the part of
  /// the `ExecutionContext` that is given to a system
  /// (`AbstractDispatcher.scala:597-624`), but only when an actor that blocks its
  /// worker leaves another one to the application. Otherwise the actors get a pool
  /// of their own, as a system without an `ExecutionContext` does.
  #[must_use]
  pub const fn decide(workers: usize) -> Self {
    if workers > 1 {
      Self::RunOnWorkers
    } else {
      Self::RunOnEnteredThreads
    }
  }
}
