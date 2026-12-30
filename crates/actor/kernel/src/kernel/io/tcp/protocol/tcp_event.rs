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

//! What the manager, a listener or a connection tells.

use core::net::SocketAddr;

use super::CommandFailed;
use crate::kernel::bytes::byte_string::ByteString;

/// What the manager, a listener or a connection tells. Mirrors `Tcp.Event`.
///
/// [`ConnectionClosed`](super::ConnectionClosed) is a type of its own, because the end of a connection is
/// no dead letter when nobody hears of it.
#[derive(Clone, Debug)]
pub enum TcpEvent {
  /// The sender listens at this address.
  Bound(SocketAddr),
  /// The sender does not listen any more, and its socket is closed.
  Unbound,
  /// The sender is a new connection, which waits for a [`Register`](super::Register).
  Connected {
    /// The address of the peer.
    remote: SocketAddr,
    /// The address of this side.
    local: SocketAddr,
  },
  /// The peer sent these bytes.
  Received(ByteString),
  /// A command failed.
  CommandFailed(CommandFailed),
  /// The sender takes writes again.
  WritingResumed,
}
