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

//! Why an association stops one of its streams (`StopSignal`, `Association.scala:126-128`).

use core::{error::Error, fmt};

/// Why an association stops one of its streams. The next message starts it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundStopError {
  /// Nothing was sent for a while (`OutboundStreamStopIdleSignal`).
  Idle,
  /// The peer is quarantined (`OutboundStreamStopQuarantinedSignal`).
  Quarantined,
}

impl fmt::Display for OutboundStopError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(match self {
      | Self::Idle => "the outbound stream was idle",
      | Self::Quarantined => "the peer of the outbound stream is quarantined",
    })
  }
}

impl Error for OutboundStopError {}
