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

//! What happened to a socket.

use core::net::SocketAddr;

use super::errors::IoError;
use super::ids::{AcceptedId, ChannelKey, OperationId};
use super::requests::Interest;

/// What happened to a socket. Each event names the registration and, except [`Closed`](Self::Closed), the
/// request that it ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IoEvent {
  /// A listener listens.
  Bound {
    /// The listener.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
    /// The address with the port that was chosen.
    local: SocketAddr,
  },
  /// A listener could not be made ready.
  BindFailed {
    /// The listener.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
    /// The reason.
    error: IoError,
  },
  /// A connection is established, or an accepted one is adopted.
  Connected {
    /// The connection.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
    /// The address of the peer.
    remote: SocketAddr,
    /// The address of this side.
    local: SocketAddr,
  },
  /// A connection could not be established or adopted.
  ConnectFailed {
    /// The connection.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
    /// The reason.
    error: IoError,
  },
  /// The socket was ready to finish its connect, and the connect is not finished. The kernel tries again
  /// with [`finish_connect`](super::IoSelector::finish_connect).
  ConnectPending {
    /// The connection.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
  },
  /// A listener has a new connection.
  Accepted {
    /// The listener.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
    /// The socket, which the selector keeps until it is taken.
    accepted: AcceptedId,
  },
  /// A [`Try`](super::requests::AcceptMode::Try) found no connection.
  AcceptWouldBlock {
    /// The listener.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
  },
  /// An accept failed.
  AcceptFailed {
    /// The listener.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
    /// The reason.
    error: IoError,
  },
  /// An accept was cancelled.
  AcceptCancelled {
    /// The listener.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
  },
  /// A connection was ready when the event was made. The next read or write may still find nothing to do.
  Ready {
    /// The connection.
    key: ChannelKey,
    /// The request that ends.
    op: OperationId,
    /// What the connection is ready for.
    interest: Interest,
  },
  /// The socket is closed, and nothing of the registration is left at the host. The last event of `key`,
  /// and it comes once.
  Closed {
    /// The registration that ended.
    key: ChannelKey,
  },
}

impl IoEvent {
  /// The registration that the event is about.
  #[must_use]
  pub const fn key(&self) -> ChannelKey {
    match self {
      | Self::Bound { key, .. }
      | Self::BindFailed { key, .. }
      | Self::Connected { key, .. }
      | Self::ConnectFailed { key, .. }
      | Self::ConnectPending { key, .. }
      | Self::Accepted { key, .. }
      | Self::AcceptWouldBlock { key, .. }
      | Self::AcceptFailed { key, .. }
      | Self::AcceptCancelled { key, .. }
      | Self::Ready { key, .. }
      | Self::Closed { key } => *key,
    }
  }
}
