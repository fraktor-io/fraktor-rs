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

//! How a connection ended.

use fraktor_actor_port::io::errors::IoError;

use crate::kernel::actor::dead_letter::DeadLetterSuppression;

/// How a connection ended. The socket is closed when somebody hears of it. Mirrors `Tcp.ConnectionClosed`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionClosed {
  /// Somebody sent [`Close`](super::CloseCommand::Close).
  Closed,
  /// Somebody sent [`Abort`](super::CloseCommand::Abort).
  Aborted,
  /// The peer ended the connection.
  PeerClosed,
  /// The connection broke.
  ErrorClosed(IoError),
}

impl ConnectionClosed {
  /// Why the connection broke, and `None` for any other end. Mirrors `getErrorCause`.
  #[must_use]
  pub const fn error_cause(&self) -> Option<&IoError> {
    match self {
      | Self::ErrorClosed(cause) => Some(cause),
      | Self::Closed | Self::Aborted | Self::PeerClosed => None,
    }
  }
}

impl DeadLetterSuppression for ConnectionClosed {}
