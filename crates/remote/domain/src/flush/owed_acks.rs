// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The acknowledgements that one system still owes (`FlushOnShutdown.scala:57,83-88`).

/// How many `ActorSystemTerminatingAck` a flush still waits for from one system.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwedAcks(u32);

impl OwedAcks {
  /// The acknowledgements that the termination hint to a system asked for. It may be none, and the
  /// flush waits for that system all the same, once it waits at all (`FlushOnShutdown.scala:57`).
  #[must_use]
  pub const fn new(count: u32) -> Self {
    Self(count)
  }

  /// The number of acknowledgements.
  #[must_use]
  pub const fn count(self) -> u32 {
    self.0
  }

  /// What the system owes after one acknowledgement, or `None` when the flush waits for it no longer
  /// (`FlushOnShutdown.scala:83-88`).
  #[must_use]
  pub const fn after_ack(self) -> Option<Self> {
    if self.0 <= 1 {
      None
    } else {
      Some(Self(self.0 - 1))
    }
  }
}
