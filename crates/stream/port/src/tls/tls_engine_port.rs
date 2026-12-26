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

//! A TLS engine in the shape of `javax.net.ssl.SSLEngine` (`TLSActor.scala`, `TlsGraphStage.scala`,
//! `io_tls.qnt`).

use alloc::vec::Vec;

use super::{TlsEngineResult, TlsHandshakeStatus, TlsSession};
use crate::PortIoError;

/// Sans-IO TLS: the stage moves bytes between the user and transport sides with wrap and unwrap.
pub trait TlsEnginePort: Send {
  /// Starts or restarts the handshake (`beginHandshake`, also the TLS 1.2 renegotiation).
  ///
  /// # Errors
  /// Returns the engine failure.
  fn begin_handshake(&mut self) -> Result<(), PortIoError>;

  /// Encrypts plaintext from `source` into `destination` (`wrap`).
  ///
  /// # Errors
  /// Returns the engine failure (`SSLException`).
  fn wrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError>;

  /// Decrypts transport bytes from `source` into `destination` (`unwrap`).
  ///
  /// # Errors
  /// Returns the engine failure (`SSLException`).
  fn unwrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError>;

  /// Returns the current handshake status (`getHandshakeStatus`).
  fn handshake_status(&self) -> TlsHandshakeStatus;

  /// Returns the negotiated session (`getSession`), or `None` before the handshake has finished.
  fn session(&self) -> Option<TlsSession>;

  /// Signals that no more transport bytes arrive (`closeInbound`).
  ///
  /// # Errors
  /// Returns the truncation failure when the peer did not send `close_notify`.
  fn close_inbound(&mut self) -> Result<(), PortIoError>;

  /// Starts sending `close_notify` (`closeOutbound`).
  fn close_outbound(&mut self);

  /// Returns `true` once the inbound side is done (`isInboundDone`).
  fn is_inbound_done(&self) -> bool;

  /// Returns `true` once the outbound side is done (`isOutboundDone`).
  fn is_outbound_done(&self) -> bool;
}
