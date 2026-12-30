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

//! What the manager or a connection tells.

use super::CommandFailed;
use crate::kernel::bytes::byte_string::ByteString;

/// What the manager or a connection tells. Mirrors `UdpConnected.Event`.
#[derive(Clone, Debug)]
pub enum UdpConnectedEvent {
  /// The sender is a connection that is ready. Nothing says whether the peer is there.
  Connected,
  /// The sender has closed its socket.
  Disconnected,
  /// A datagram of the peer came. What did not fit into the buffer is lost.
  Received(ByteString),
  /// A command failed.
  CommandFailed(CommandFailed),
}
