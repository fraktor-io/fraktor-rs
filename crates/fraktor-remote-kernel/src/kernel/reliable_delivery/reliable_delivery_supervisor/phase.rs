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

//! Lifecycle phase of `ReliableDeliverySupervisor`.

/// Operational phase of `ReliableDeliverySupervisor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryPhase {
  /// Active writer accepting sends, ACKs, and redelivery ticks.
  Active,
  /// Association failed or reconnecting; outbound traffic is gated until ungate.
  Gated {
    /// Whether the previous writer has terminated.
    writer_terminated: bool,
    /// Whether an early ungate or reconnect was requested before writer termination.
    early_ungate_requested: bool,
  },
  /// No active writer; waiting for new traffic, redelivery, or silence timeout.
  Idle,
  /// Flushing remaining messages to the writer before stopping.
  FlushWait,
  /// Supervisor has stopped.
  Stopped,
}
