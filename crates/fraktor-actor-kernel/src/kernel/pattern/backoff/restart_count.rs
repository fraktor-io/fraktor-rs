// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Reply carrying the current restart count of a backoff supervisor.

/// Reply to [`GetRestartCount`](super::GetRestartCount) containing the current
/// restart count.
///
/// Mirrors `org.apache.pekko.pattern.BackoffSupervisor.RestartCount`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestartCount {
  count: u32,
}

impl RestartCount {
  /// Creates a reply holding `count`.
  pub fn new(count: u32) -> Self {
    Self { count }
  }

  /// Returns the current restart count.
  pub fn count(self) -> u32 {
    self.count
  }
}
