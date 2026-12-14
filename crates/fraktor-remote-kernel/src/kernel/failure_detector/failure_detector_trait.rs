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

//! The `FailureDetector` interface (`FailureDetector.scala:22-41`).

/// Registers heartbeat events of a monitored resource and decides its availability.
pub trait FailureDetector {
  /// Returns `true` if the resource is considered up and healthy, or `false` otherwise.
  fn is_available(&self) -> bool;

  /// Returns `true` once at least one heartbeat has been recorded.
  fn is_monitoring(&self) -> bool;

  /// Records a heartbeat arrival from the monitored resource.
  fn heartbeat(&mut self);
}
