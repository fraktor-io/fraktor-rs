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

//! Terminal association errors escalating from `ReliableDeliverySupervisor`.

use core::fmt;

/// Catastrophic association failure triggering quarantine in `EndpointManager`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HopelessAssociationError {
  /// The remote system presented an incarnation that has already been quarantined (`refuseUid`).
  QuarantinedIncarnation(i32),
  /// System message delivery exceeded the configured bailout deadline while gated.
  DeliveryTimeout,
  /// Remote system remained idle beyond `quarantine-after-silence`.
  TooLongIdle,
  /// The resend buffer reached its configured capacity.
  ResendBufferCapacityReached(usize),
  /// A selective NACK requested a sequence number no longer present in the buffer.
  ResendUnfulfillable,
  /// Attempted to buffer a system message whose sequence number is not strictly monotonic.
  NonMonotonicSeq(u64, Option<u64>),
}

impl fmt::Display for HopelessAssociationError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::QuarantinedIncarnation(incarnation) => write!(f, "remote UID [{incarnation}] is quarantined"),
      | Self::DeliveryTimeout => write!(f, "delivery of system messages timed out"),
      | Self::TooLongIdle => write!(f, "remote system has been silent for too long"),
      | Self::ResendBufferCapacityReached(cap) => write!(f, "resend buffer capacity [{cap}] reached"),
      | Self::ResendUnfulfillable => write!(f, "unable to fulfill selective resend request"),
      | Self::NonMonotonicSeq(seq, max) => write!(f, "seq [{seq}] is not greater than [{max:?}]"),
    }
  }
}
