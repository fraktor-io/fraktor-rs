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

//! Capacity and consumer requirements of the two FIFO queue classes.

/// Queue markers used by the single-consumer mailbox factories.
#[derive(Clone, Copy)]
pub enum FifoPolicy {
  /// A node queue with no bound and one consumer.
  SingleConsumerUnbounded,
  /// A bounded queue with Pekko's multiple-consumer marker.
  Bounded,
}

impl FifoPolicy {
  /// Whether the dispatcher must supply a capacity.
  pub const fn is_bounded(self) -> bool {
    matches!(self, Self::Bounded)
  }

  /// Whether this queue satisfies an unbounded requirement.
  pub const fn accepts_unbounded(self) -> bool {
    !self.is_bounded()
  }

  /// Whether the queue meets the balancing dispatcher's sharing requirement.
  pub const fn supports_multiple_consumers(self) -> bool {
    matches!(self, Self::Bounded)
  }
}
