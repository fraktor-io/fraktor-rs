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

//! The single-element slot of `Source.actorRefWithBackpressure` (`ActorRefBackpressureSource.scala:58-97`).

use super::{AckGateAdmission, AckPush, DrainingCompletion};

/// Whether an element waits for downstream demand (and the producer for its ack).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckGate {
  /// No element waits.
  Empty,
  /// One element waits to be pushed; its producer has not been acked.
  Pending,
}

impl AckGate {
  /// Admits a new element: accepted into an empty slot, an overrun when one already waits.
  #[must_use]
  pub const fn admit(self) -> AckGateAdmission {
    match self {
      | Self::Empty => AckGateAdmission::Accepted,
      | Self::Pending => AckGateAdmission::Overrun,
    }
  }

  /// Returns the gate after an admission.
  #[must_use]
  pub const fn after_admission(self, admission: AckGateAdmission) -> Self {
    match admission {
      | AckGateAdmission::Accepted => Self::Pending,
      | AckGateAdmission::Overrun => self,
    }
  }

  /// Attempts a push: a pending element goes downstream when it can, the slot is cleared before
  /// the ack leaves, and a completing stage completes once the slot is empty.
  #[must_use]
  pub const fn try_push(self, out_available: bool, completing: bool) -> AckPush {
    let push_and_ack = out_available && matches!(self, Self::Pending);
    let gate = if push_and_ack { Self::Empty } else { self };
    let remaining = match gate {
      | Self::Empty => 0,
      | Self::Pending => 1,
    };
    AckPush { gate, push_and_ack, complete: DrainingCompletion::completes(completing, remaining) }
  }
}
