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

//! What the kernel does after a change to a dispatcher's lifecycle.

/// The effect a [`DispatcherLifecycle`](super::DispatcherLifecycle) step asks
/// of the kernel, which does it outside the lock that took the step.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum LifecycleStep {
  /// Nothing to do.
  Nothing,
  /// Hand the scheduler a shutdown action that runs after `shutdown-timeout`
  /// (`scheduleShutdownAction`). When the scheduler refuses it, report that
  /// with [`schedule_refused`](super::DispatcherLifecycle::schedule_refused).
  ScheduleShutdown,
  /// Shut the executor down (`Dispatcher.shutdown`).
  ShutdownExecutor,
  /// Make a new executor (the lazy executor of `LazyExecutorServiceDelegate`).
  CreateExecutor,
}
