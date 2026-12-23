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

//! Start and admission of a `PartitionHub` (`Hub.scala:1332-1359,1383-1386,1403-1420`).

use crate::hub::PartitionAdmission;

/// Whether a `PartitionHub` has started, and which elements it takes.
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

  /// Counts the `attached` consumers after a registration. Once there are enough, the hub has started
  /// for good (`Hub.scala:1412-1414`).
  #[must_use]
  pub const fn on_registrations(self, attached: usize) -> Self {
    Self { initialized: self.initialized || attached >= self.start_after, ..self }
  }

  /// Whether the elements that waited for a consumer are routed now (`Hub.scala:1348-1352,1415-1418`).
  #[must_use]
  pub const fn releases_waiting(self, attached: usize) -> bool {
    self.initialized && attached > 0
  }

  // A hub that needs no consumer pulls from the start (`Hub.scala:1335-1336`).
  const fn has_started(self) -> bool {
    self.initialized || self.start_after == 0
  }

  /// Judges an element that is offered while `buffered` elements are queued or waiting.
  ///
  /// `open` tells whether the hub still has an upstream. With a positive number of consumers to start
  /// with, the hub takes nothing before that many were attached (`Hub.scala:1332-1337,1383-1386`).
  #[must_use]
  pub const fn admit(self, open: bool, buffered: usize, attached: usize) -> PartitionAdmission {
    if !open || !self.has_started() || buffered >= self.buffer_size {
      return PartitionAdmission::Refuse;
    }
    if attached == 0 {
      PartitionAdmission::Wait
    } else {
      PartitionAdmission::Route
    }
  }
}
