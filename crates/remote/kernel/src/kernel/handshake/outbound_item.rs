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

//! What the outbound lane pushes downstream.

use crate::kernel::control::HandshakeReq;

/// An element of the outbound lane. Stage 1B carries user messages only; a lane that carries
/// system messages fails when one cannot be serialized instead of dropping it
/// (`Codecs.scala:178-184`), so that branch comes with the system message envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundItem<M> {
  /// A handshake request the lane injects.
  HandshakeReq(HandshakeReq),
  /// A user message.
  User(M),
}
