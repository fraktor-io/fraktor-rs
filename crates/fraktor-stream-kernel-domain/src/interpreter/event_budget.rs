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

//! Pure `eventLimit` budget counter (`GraphInterpreter.scala:491-580`).

/// Tracks how many events have been processed against `event_limit` in one `execute` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventBudget {
  /// Upper bound on events for this `execute` invocation.
  pub limit: u32,
  /// Number of events processed so far (`processed <= limit`).
  pub processed: u32,
}

impl EventBudget {
  /// Creates a fresh budget with `processed = 0`.
  #[must_use]
  pub const fn new(limit: u32) -> Self {
    Self { limit, processed: 0 }
  }

  /// Returns remaining event budget (`limit - processed`).
  #[must_use]
  pub const fn remaining(self) -> u32 {
    self.limit.saturating_sub(self.processed)
  }

  /// Consumes one event if `processed < limit`, returning `None` when exhausted.
  #[must_use]
  pub const fn consume_one(self) -> Option<Self> {
    if self.processed < self.limit {
      Some(Self { limit: self.limit, processed: self.processed + 1 })
    } else {
      None
    }
  }
}
