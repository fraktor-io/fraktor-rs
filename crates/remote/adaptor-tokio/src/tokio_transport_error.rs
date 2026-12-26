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

//! Errors raised by the Tokio Artery TCP transport.

use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_remote_port::tls::TlsError;

/// Errors produced when binding, connecting, or framing over `tokio::net` TCP sockets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokioTransportError {
  /// Binding the TCP listener failed (message starts with `"Failed to bind TCP"`).
  FailedToBind(String),
  /// Underlying async socket I/O error.
  Io(String),
  /// Connection header magic did not match any configured `tcp-magic`.
  InvalidMagic,
  /// Frame length prefix decoded as negative.
  InvalidFrameLength,
  /// Frame length exceeded the configured lane maximum.
  FrameTooLarge,
  /// Complete frame belonged to an unassigned Artery stream identifier.
  UnknownStream(u8),
  /// Socket reached EOF inside the connection header, length prefix, or frame body.
  Truncated,
  /// Operation was attempted on a closed TCP connection.
  Closed,
  /// One side refused the TLS session of the other, or the session failed.
  Tls(TlsError),
  /// The configured transport encrypts, so it opens no plaintext connection.
  PlaintextRefused,
}

impl Display for TokioTransportError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::FailedToBind(m) | Self::Io(m) => f.write_str(m),
      | Self::InvalidMagic => f.write_str("invalid Artery TCP magic"),
      | Self::InvalidFrameLength => f.write_str("negative Artery TCP frame length"),
      | Self::FrameTooLarge => f.write_str("Artery TCP frame exceeds limit"),
      | Self::UnknownStream(id) => write!(f, "unknown Artery TCP stream id: {id}"),
      | Self::Truncated => f.write_str("truncated Artery TCP frame at EOF"),
      | Self::Closed => f.write_str("Artery TCP connection is closed"),
      | Self::Tls(error) => Display::fmt(error, f),
      | Self::PlaintextRefused => f.write_str("the configured transport opens TLS connections only"),
    }
  }
}

impl Error for TokioTransportError {}
