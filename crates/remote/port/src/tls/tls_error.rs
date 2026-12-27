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

//! Why there is no TLS session (`SslTransportException`, `SSLHandshakeException`).

#[cfg(test)]
#[path = "tls_error_test.rs"]
mod tests;

use alloc::string::String;
use core::{error::Error, fmt};

/// Why a connection has no TLS session, or has lost it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsError {
  /// The record processor failed or could not be created. During a handshake, one side refused the other.
  Failed(String),
  /// The engine provider refused the session after the handshake.
  SessionRefused(String),
  /// The connection ended during the handshake.
  HandshakeInterrupted,
}

impl fmt::Display for TlsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Failed(reason) => write!(formatter, "TLS failed: {reason}"),
      | Self::SessionRefused(reason) => write!(formatter, "TLS session refused: {reason}"),
      | Self::HandshakeInterrupted => formatter.write_str("the connection ended during the TLS handshake"),
    }
  }
}

impl Error for TlsError {}
