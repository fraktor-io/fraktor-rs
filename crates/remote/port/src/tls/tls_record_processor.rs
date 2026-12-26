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

//! The TLS record processor of one connection (`javax.net.ssl.SSLEngine`, as `TLSActor.scala` drives it).

use alloc::vec::Vec;

use super::{TlsError, TlsSession};

/// Encrypts and decrypts the bytes of one connection, and never touches its socket.
///
/// The transport hands over what it reads, and writes what [`take_ciphertext`](Self::take_ciphertext)
/// returns. It does so until [`session`](Self::session) shows that the handshake is over, and after
/// every other call from then on.
pub trait TlsRecordProcessor: Send {
  /// Decrypts `ciphertext` from the peer and appends the plaintext to `plaintext` (`unwrap`).
  ///
  /// # Errors
  ///
  /// Returns the failure that ends the connection. The alert for the peer is in
  /// [`take_ciphertext`](Self::take_ciphertext) then.
  fn receive(&mut self, ciphertext: &[u8], plaintext: &mut Vec<u8>) -> Result<(), TlsError>;

  /// Encrypts `plaintext` for the peer (`wrap`).
  ///
  /// # Errors
  ///
  /// Returns the failure that ends the connection.
  fn send(&mut self, plaintext: &[u8]) -> Result<(), TlsError>;

  /// Appends what the peer has to receive next to `ciphertext`.
  ///
  /// # Errors
  ///
  /// Returns the failure that ends the connection.
  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError>;

  /// The session, or `None` during the handshake.
  fn session(&self) -> Option<TlsSession>;

  /// Tells the peer that no more plaintext follows (`closeOutbound`, the `close_notify` alert).
  fn close_outbound(&mut self);

  /// Whether the peer has said that no more plaintext follows (`isInboundDone`).
  fn is_inbound_done(&self) -> bool;
}
