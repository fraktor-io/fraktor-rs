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

//! Message classification for inbound quarantine reply suppression
//! (`InboundQuarantineCheck.scala:43-83`).

/// Classification of an inbound message for quarantine reply rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundPacketKind {
  /// Ordinary payload or non-heartbeat `ActorSelectionMessage` eligible for a `Quarantined` reply.
  Payload,
  /// `HeartbeatMessage` or `ActorSelectionMessage` wrapping a heartbeat; suppresses replies.
  Heartbeat,
  /// `Quarantined` control notice; suppresses replies to avoid reply loops.
  Quarantined,
}
