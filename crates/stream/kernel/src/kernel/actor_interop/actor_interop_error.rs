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

//! The failures of the stages that exchange elements with an actor.

use core::{error::Error, fmt};

/// Why a source or a sink that is connected to an actor fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorInteropError {
  /// An actor sent an element before the previous one was acknowledged
  /// (`ActorRefBackpressureSource.scala:75`).
  ElementBeforeAck,
  /// `ActorRefSource` cannot backpressure the actors that send to it (`ActorRefSource.scala:162`).
  BackpressureUnsupported,
  /// The input buffer of an actor sink has no room (`ActorRefBackpressureSinkStage.scala:46`).
  ZeroBufferSize,
}

impl fmt::Display for ActorInteropError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::ElementBeforeAck => "Received new element before ack was signaled back",
      | Self::BackpressureUnsupported => "Backpressure is not supported",
      | Self::ZeroBufferSize => "Buffer size must be greater than 0",
    })
  }
}

impl Error for ActorInteropError {}
