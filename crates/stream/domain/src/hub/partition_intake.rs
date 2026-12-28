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

//! When a `PartitionHub` asks its producer and calls its partitioner
//! (`Hub.scala:1296,1332-1359,1383-1398,1411-1420,1479-1484`).

/// Whether a `PartitionHub` has started, and the size of its buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionIntake {
  start_after: usize,
  buffer_size: usize,
  initialized: bool,
}

impl PartitionIntake {
  /// Intake of a new hub, or `None` for an empty buffer (`Hub.scala:1282`).
  #[must_use]
  pub const fn new(start_after: usize, buffer_size: usize) -> Option<Self> {
    if buffer_size == 0 {
      return None;
    }
    Some(Self { start_after, buffer_size, initialized: false })
  }

  /// Whether the hub asks for its first element without a consumer (`Hub.scala:1335-1336`).
  #[must_use]
  pub const fn asks_at_once(self) -> bool {
    self.start_after == 0
  }

  /// Counts the `attached` consumers after a registration. Once there are enough, the hub has started
  /// for good (`Hub.scala:1411-1413`).
  #[must_use]
  pub const fn on_registrations(self, attached: usize) -> Self {
    Self { initialized: self.initialized || attached >= self.start_after, ..self }
  }

  /// Whether the partitioner chooses a consumer now, or the elements wait (`Hub.scala:1348-1352`).
  #[must_use]
  pub const fn routes(self, attached: usize) -> bool {
    self.initialized && attached > 0
  }

  /// Whether another element fits behind the `buffered` ones (`Hub.scala:1339-1346`).
  #[must_use]
  pub const fn has_room(self, buffered: usize) -> bool {
    buffered < self.buffer_size
  }

  /// Whether the hub asks again after news from a consumer (`Hub.scala:1383-1386`).
  #[must_use]
  pub const fn goes_on(self, buffered: usize) -> bool {
    self.initialized && self.has_room(buffered)
  }

  /// Whether a consumer that takes one of the `buffered` elements tells the hub. It does when they fill
  /// half of the buffer, rounded up (`Hub.scala:1296,1479-1484`).
  #[must_use]
  pub const fn is_half_full(self, buffered: usize) -> bool {
    buffered == self.buffer_size / 2 + self.buffer_size % 2
  }
}
