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

use fraktor_actor_kernel_domain::actor::Address;

use super::{BarrierResult, Termination};
use crate::testconductor::{throttle_domain::Direction, RoleName};

/// What the controller side sends to a client (`ClientOp` in `DataTypes.scala:27`).
#[derive(Clone, Debug, PartialEq)]
pub enum ClientOp {
  /// All participants are there, or an operation is complete.
  Done,
  /// The end of a barrier.
  BarrierResult(BarrierResult),
  /// The address of a node.
  AddressReply {
    /// The node.
    node: RoleName,
    /// Its address.
    addr: Address,
  },
  /// The client throttles what it exchanges with `target`.
  Throttle {
    /// The other node.
    target: Address,
    /// What it throttles.
    direction: Direction,
    /// The rate in megabits per second.
    rate_mbit: f32,
  },
  /// The client ends its connections to `target`.
  Disconnect {
    /// The other node.
    target: Address,
    /// Whether it resets them.
    abort: bool,
  },
  /// The client ends.
  Terminate(Termination),
}

impl ClientOp {
  /// Returns whether the client answers with `Done` (`ConfirmedClientOp` in `DataTypes.scala:32`).
  #[must_use]
  pub const fn is_confirmed(&self) -> bool {
    matches!(self, Self::Throttle { .. } | Self::Disconnect { .. } | Self::Terminate(_))
  }
}
