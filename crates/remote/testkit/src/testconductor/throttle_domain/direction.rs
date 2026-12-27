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

/// Which payloads of a node a command rules (`ThrottlerTransportAdapter.scala:63-104`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
  /// What the node sends.
  Send,
  /// What the node receives.
  Receive,
  /// Both.
  Both,
}

impl Direction {
  /// Returns whether a command for `self` rules `other`.
  #[must_use]
  pub const fn includes(self, other: Self) -> bool {
    match self {
      | Self::Both => true,
      | Self::Send => matches!(other, Self::Send),
      | Self::Receive => matches!(other, Self::Receive),
    }
  }
}
