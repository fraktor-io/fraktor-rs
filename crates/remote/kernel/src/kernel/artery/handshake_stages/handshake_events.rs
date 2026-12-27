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

//! Transport operations invoked outside the association lock.
use super::HandshakeEnvelope;
use crate::kernel::control::UniqueAddress;
use fraktor_actor_kernel::kernel::message::Message;

/// The control stream and transport lifecycle of one peer.
pub trait HandshakeEvents: Send + Sync {
  /// Enqueue a handshake response or quarantine notice on the peer's control stream.
  fn send_control(&self, message: Message);
  /// Publish a drop for an unregistered origin.
  fn unknown_origin(&self, envelope: &HandshakeEnvelope);
  /// Report a malformed flush or shutdown request.
  fn missing_sender(&self, envelope: &HandshakeEnvelope);
  /// Identify application and actor-selection heartbeat messages.
  fn is_heartbeat(&self, message: &Message) -> bool;
  /// Whether the transport has shut down during the flush delay.
  fn is_shutdown(&self) -> bool;
  /// Notify the transport that this incarnation was retired after a graceful shutdown.
  fn harmless_quarantine(&self, from: &UniqueAddress);
}
