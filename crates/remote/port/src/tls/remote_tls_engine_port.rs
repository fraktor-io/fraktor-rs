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

//! The provider of the TLS engines (`SSLEngineProvider.scala:24-44`).

use alloc::boxed::Box;

use super::{TlsError, TlsRecordProcessor, TlsSession};

/// Creates the TLS record processor of each connection, and has the last word on its session.
///
/// The record processor checks the certificate of the peer during the handshake. The provider is asked after a
/// handshake that succeeded, and before a byte of the peer reaches the remote kernel.
pub trait RemoteTlsEnginePort: Send + Sync {
  /// The record processor of an inbound connection to `hostname` and `port`, where the transport is bound.
  ///
  /// # Errors
  ///
  /// Returns the reason why there is no record processor.
  fn create_server_processor(&self, hostname: &str, port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError>;

  /// The record processor of an outbound connection to `hostname` and `port` of the peer.
  ///
  /// # Errors
  ///
  /// Returns the reason why there is no record processor.
  fn create_client_processor(&self, hostname: &str, port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError>;

  /// Verifies the session of an outbound connection to `hostname`.
  ///
  /// # Errors
  ///
  /// Returns the reason why the transport must close the connection.
  fn verify_client_session(&self, hostname: &str, session: &TlsSession) -> Result<(), TlsError>;

  /// Verifies the session of an inbound connection to `hostname`.
  ///
  /// # Errors
  ///
  /// Returns the reason why the transport must close the connection.
  fn verify_server_session(&self, hostname: &str, session: &TlsSession) -> Result<(), TlsError>;
}
