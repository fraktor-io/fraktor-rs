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

//! Adapts a classic scheduler to the typed scheduling API.

use alloc::sync::Arc;

use crate::scheduler::Scheduler;

/// Adapts a classic scheduler to the typed scheduling API.
///
/// Mirrors `ClassicSchedulerOps` in Pekko's `scaladsl/adapter/package.scala`.
pub trait ClassicSchedulerOps {
  /// Returns a typed view of the same scheduler.
  fn to_typed(&self) -> Arc<dyn Scheduler>;
}
