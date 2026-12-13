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

//! Conversion of a typed scheduler to its underlying classic scheduler.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler as ClassicScheduler;

mod classic_scheduler_ops;

/// Converts a typed scheduler to the classic one it wraps.
///
/// Mirrors `TypedSchedulerOps` in Pekko's `scaladsl/adapter/package.scala`.
pub trait TypedSchedulerOps {
  /// Returns a handle to the original classic scheduler instance.
  fn to_classic(&self) -> Arc<dyn ClassicScheduler>;
}
