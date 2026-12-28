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

//! One TLS connection of `rustls` as the record processor of a transport.

use std::io::{Read, Write};

use fraktor_remote_port::tls::{TlsError, TlsRecordProcessor, TlsSession};
use rustls::{CipherSuite, Connection, ProtocolVersion};

/// A `rustls` connection, which holds no more than what the transport has not taken yet.
#[derive(Debug)]
pub(super) struct RustlsRecordProcessor {
  connection: Connection,
  inbound_done: bool,
}

impl RustlsRecordProcessor {
  pub(super) fn new(mut connection: Connection) -> Self {
    // The transport takes the ciphertext after every call, and a frame may exceed the default limit.
    connection.set_buffer_limit(None);
    Self { connection, inbound_done: false }
  }
}

pub(super) fn failed(reason: impl ToString) -> TlsError {
  TlsError::Failed(reason.to_string())
}

/// The name in the configuration (`TLSv1.3`). `rustls` writes `TLSv1_3`.
pub(super) fn protocol_name(version: ProtocolVersion) -> String {
  format!("{version:?}").replace('_', ".")
}

/// The registered name (`TLS_AES_128_GCM_SHA256`). `rustls` writes `TLS13_AES_128_GCM_SHA256`.
pub(super) fn cipher_suite_name(suite: CipherSuite) -> String {
  format!("{suite:?}").replacen("TLS13_", "TLS_", 1)
}

impl TlsRecordProcessor for RustlsRecordProcessor {
  fn receive(&mut self, mut ciphertext: &[u8], plaintext: &mut Vec<u8>) -> Result<(), TlsError> {
    while !ciphertext.is_empty() {
      if self.connection.read_tls(&mut ciphertext).map_err(failed)? == 0 {
        // What follows `close_notify` does not count.
        break;
      }
      let state = self.connection.process_new_packets().map_err(failed)?;
      let start = plaintext.len();
      plaintext.resize(start + state.plaintext_bytes_to_read(), 0);
      self.connection.reader().read_exact(&mut plaintext[start..]).map_err(failed)?;
      self.inbound_done |= state.peer_has_closed();
    }
    Ok(())
  }

  fn send(&mut self, plaintext: &[u8]) -> Result<(), TlsError> {
    self.connection.writer().write_all(plaintext).map_err(failed)
  }

  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError> {
    while self.connection.wants_write() {
      self.connection.write_tls(ciphertext).map_err(failed)?;
    }
    Ok(())
  }

  fn session(&self) -> Option<TlsSession> {
    if self.connection.is_handshaking() {
      return None;
    }
    let protocol = protocol_name(self.connection.protocol_version()?);
    let cipher_suite = cipher_suite_name(self.connection.negotiated_cipher_suite()?.suite());
    let certificates = self.connection.peer_certificates().unwrap_or_default();
    Some(TlsSession::new(protocol, cipher_suite, certificates.iter().map(|certificate| certificate.to_vec()).collect()))
  }

  fn close_outbound(&mut self) {
    self.connection.send_close_notify();
  }

  fn is_inbound_done(&self) -> bool {
    self.inbound_done
  }
}
