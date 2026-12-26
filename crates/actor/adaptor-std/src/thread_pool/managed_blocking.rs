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

//! Managed blocking sections for [`ForkJoinExecutor`](super::ForkJoinExecutor)
//! worker threads (#2715).

use super::fork_join_executor::run_blocking;

/// Runs a potentially blocking closure `f`, signalling the current
/// [`ForkJoinExecutor`](super::ForkJoinExecutor) to compensate for the blocked
/// worker thread while `f` executes.
///
/// Mirrors Apache Pekko v2.0.0's `PekkoForkJoinWorkerThread.blockOn` and
/// `PekkoManagedBlocker`
/// (`actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232`)
/// together with `fork-join-executor.maximum-pool-size` and `minimum-runnable`
/// (`actor/src/main/resources/reference.conf:492-514`).
///
/// - On a [`ForkJoinExecutor`](super::ForkJoinExecutor) worker thread, marks
///   the worker as blocked for the duration of `f` (including nested calls and
///   panic unwinds) so the pool can unpark or spawn a bounded compensating
///   worker thread up to
///   [`ForkJoinConfig::max_pool_size`](super::ForkJoinConfig::max_pool_size)
///   when non-blocked runnable capacity drops below
///   [`ForkJoinConfig::minimum_runnable`](super::ForkJoinConfig::minimum_runnable).
/// - Outside a [`ForkJoinExecutor`](super::ForkJoinExecutor) worker thread,
///   executes `f` directly without pool interaction.
pub fn blocking<F, R>(f: F) -> R
where
  F: FnOnce() -> R,
{
  run_blocking(f)
}
