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

//! A command to the manager or a connection.

use super::{Connect, Send};

/// A command to the manager or a connection. Mirrors `UdpConnected.Command`.
#[derive(Clone, Debug)]
pub enum UdpConnectedCommand {
  /// Asks the manager for a socket with one peer.
  Connect(Connect),
  /// Asks a connection to send a datagram.
  Send(Send),
  /// Asks a connection to stop reading. Datagrams that the host has already told of may still come, and the
  /// batch that reads them turns reading on again.
  SuspendReading,
  /// Asks a connection to read again.
  ResumeReading,
  /// Asks a connection to close its socket and stop. The asker gets
  /// [`Disconnected`](super::UdpConnectedEvent::Disconnected).
  Disconnect,
}
