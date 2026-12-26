// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Policy hook emulating storage successes, rejections, and failures
//! (`ProcessingPolicy.scala:25-40`).

use super::ProcessingResult;

/// Emulates storage behavior for journal or snapshot operations (`ProcessingPolicy.scala:25-40`).
pub trait ProcessingPolicy<U>: Send + Sync {
  /// Decides whether the storage operation `processing_unit` for `persistence_id` succeeds,
  /// is rejected, or fails.
  fn try_process(&self, persistence_id: &str, processing_unit: &U) -> ProcessingResult;
}
