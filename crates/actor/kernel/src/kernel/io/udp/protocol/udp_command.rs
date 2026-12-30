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

//! A command to the manager, a listener or a simple sender.

use super::{Bind, Send, SimpleSender};

/// A command to the manager, a listener or a simple sender. Mirrors `Udp.Command`.
#[derive(Clone, Debug)]
pub enum UdpCommand {
  /// Asks the manager to receive datagrams at an address.
  Bind(Bind),
  /// Asks the manager for a socket that only sends.
  SimpleSender(SimpleSender),
  /// Asks a listener or a simple sender to send a datagram.
  Send(Send),
  /// Asks a listener to stop reading. Datagrams that the host has already told of may still come, and the
  /// batch that reads them turns reading on again.
  SuspendReading,
  /// Asks a listener to read again.
  ResumeReading,
  /// Asks a listener to stop. The asker gets [`Unbound`](super::UdpEvent::Unbound).
  Unbind,
}
