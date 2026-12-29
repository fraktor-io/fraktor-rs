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

use super::Termination;
use crate::testconductor::{throttle_domain::Direction, RoleName};

/// What the test conductor tells the controller to do to a node (`CommandOp` in `DataTypes.scala:29`).
#[derive(Clone, Debug, PartialEq)]
pub enum CommandOp {
  /// `node` throttles what it exchanges with `target`.
  Throttle {
    /// The node that throttles.
    node: RoleName,
    /// The other node.
    target: RoleName,
    /// What it throttles.
    direction: Direction,
    /// The rate in megabits per second. 0 lets nothing pass, and a negative rate everything.
    rate_mbit: f32,
  },
  /// `node` ends its connections to `target`.
  Disconnect {
    /// The node that ends them.
    node: RoleName,
    /// The other node.
    target: RoleName,
    /// Whether it resets them.
    abort: bool,
  },
  /// `node` ends.
  Terminate {
    /// The node.
    node: RoleName,
    /// How it ends.
    termination: Termination,
  },
}
