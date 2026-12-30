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

//! The settings of the in-memory journal (`reference.conf:262-273`).

use core::time::Duration;

/// What only the section of the in-memory journal has. The default is that of the section.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InmemJournalSettings {
  test_serialization: bool,
  delay_writes: Duration,
}

impl InmemJournalSettings {
  /// Creates the default settings: no event is serialized and no write is delayed.
  #[must_use]
  pub const fn new() -> Self {
    Self { test_serialization: false, delay_writes: Duration::ZERO }
  }

  /// Sets whether the journal serializes each event and reads it back before it stores the event
  /// (`test-serialization`).
  #[must_use]
  pub const fn with_test_serialization(mut self, test_serialization: bool) -> Self {
    self.test_serialization = test_serialization;
    self
  }

  /// Sets how long after storing its events a write completes, to take time like a real journal
  /// (`delay-writes`).
  #[must_use]
  pub const fn with_delay_writes(mut self, delay_writes: Duration) -> Self {
    self.delay_writes = delay_writes;
    self
  }

  /// Returns `test-serialization`.
  #[must_use]
  pub const fn test_serialization(&self) -> bool {
    self.test_serialization
  }

  /// Returns `delay-writes`.
  #[must_use]
  pub const fn delay_writes(&self) -> Duration {
    self.delay_writes
  }
}
