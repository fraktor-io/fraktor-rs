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

//! Where a TCP connection is between its connect and its end.

use super::{ConnectionEnd, EndVerdict};

#[cfg(test)]
#[path = "connection_phase_test.rs"]
mod tests;

/// Where a TCP connection is between its connect and its end.
///
/// Mirrors the behaviors of `TcpConnection`: `waitingForRegistration`, `connected`,
/// `closingWithPendingWrite` and `unregistering`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionPhase {
  /// The attempt is not decided.
  Connecting,
  /// The connection is established, and nobody has registered for it.
  AwaitingRegister,
  /// A handler has the connection.
  Open,
  /// The connection ends when the write that it has is finished.
  Draining(ConnectionEnd),
  /// The host closes the socket. The last phase.
  Closing,
}

impl ConnectionPhase {
  /// The connection is established. `false` when that was decided before.
  pub const fn establish(&mut self) -> bool {
    if let Self::Connecting = self {
      *self = Self::AwaitingRegister;
      true
    } else {
      false
    }
  }

  /// A handler registers. `false` when the connection does not wait for one.
  pub const fn register(&mut self) -> bool {
    if let Self::AwaitingRegister = self {
      *self = Self::Open;
      true
    } else {
      false
    }
  }

  /// Decides about an end. An abort never waits for a write, and any other end does.
  ///
  /// A connection that drains takes an abort, and an end of the peer, which takes the place of the end that it
  /// drains for. Mirrors `handleClose`.
  pub const fn end(&mut self, end: ConnectionEnd, is_write_pending: bool) -> EndVerdict {
    let waits = match (*self, end) {
      | (Self::Connecting | Self::Closing, _) | (Self::Draining(_), ConnectionEnd::Close) => return EndVerdict::Ignore,
      | (_, ConnectionEnd::Abort) => false,
      | (_, ConnectionEnd::Close | ConnectionEnd::Peer) => is_write_pending,
    };
    if waits {
      *self = Self::Draining(end);
      EndVerdict::Drain
    } else {
      *self = Self::Closing;
      EndVerdict::CloseNow
    }
  }

  /// The write that the connection drained is finished. Returns the end that comes now.
  pub const fn drained(&mut self) -> Option<ConnectionEnd> {
    if let Self::Draining(end) = *self {
      *self = Self::Closing;
      Some(end)
    } else {
      None
    }
  }

  /// The attempt or the connection fails. `false` when the connection closes already.
  pub const fn fail(&mut self) -> bool {
    if let Self::Closing = self {
      false
    } else {
      *self = Self::Closing;
      true
    }
  }

  /// Whether the connection takes writes.
  #[must_use]
  pub const fn takes_writes(self) -> bool {
    matches!(self, Self::Open)
  }
}
