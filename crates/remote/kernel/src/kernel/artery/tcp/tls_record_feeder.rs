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

//! The TLS record processor of an adaptor in the shape of an `SSLEngine` (`TlsGraphStage.scala:447-558`).

use alloc::{boxed::Box, format, vec::Vec};
use core::mem;

use fraktor_remote_kernel_domain::framing::TlsRecordPart;
use fraktor_remote_port::tls::{TlsError, TlsRecordProcessor};
use fraktor_stream_port::{
  tls::{TlsEnginePort, TlsEngineResult, TlsEngineStatus, TlsHandshakeStatus, TlsSession},
  IoErrorKind, PortIoError,
};

#[cfg(test)]
#[path = "tls_record_feeder_test.rs"]
mod tests;

/// The most plaintext in one record (RFC 8446, section 5.1).
const MAX_PLAINTEXT: usize = 1 << 14;

/// Takes one record at a time, as an `SSLEngine` does, so that the end of the handshake never comes together
/// with plaintext that no verifier has allowed.
///
/// The `close_notify` of the peer is [`TlsEngineStatus::Closed`] and asks for an answer with
/// [`TlsHandshakeStatus::NeedWrap`], also while the transport stays open. The next wrap without plaintext, or
/// `close_outbound`, makes the answer, so that plaintext that was accepted before can still go first.
pub(super) struct TlsRecordFeeder {
  processor: Box<dyn TlsRecordProcessor>,
  /// Records that the processor wants to send on its own: the handshake, an alert, or a session ticket.
  pending: Vec<u8>,
  /// How much of the current record is still to come.
  record_left: usize,
  /// Plaintext from before there is a session, such as early data.
  early: Vec<u8>,
  has_reported_session: bool,
  has_failed: bool,
  is_outbound_closed: bool,
}

fn engine_error(error: &TlsError) -> PortIoError {
  PortIoError::new(IoErrorKind::Other, format!("{error}"))
}

impl TlsRecordFeeder {
  pub(super) const fn new(processor: Box<dyn TlsRecordProcessor>) -> Self {
    Self {
      processor,
      pending: Vec::new(),
      record_left: 0,
      early: Vec::new(),
      has_reported_session: false,
      has_failed: false,
      is_outbound_closed: false,
    }
  }

  fn collect_pending(&mut self) -> Result<(), PortIoError> {
    self.processor.take_ciphertext(&mut self.pending).map_err(|error| engine_error(&error))
  }

  /// Reports the end of the handshake once, and only when nothing of it waits to be sent.
  fn status_after_call(&mut self) -> TlsHandshakeStatus {
    if !self.pending.is_empty() {
      return TlsHandshakeStatus::NeedWrap;
    }
    if self.processor.session().is_none() {
      return TlsHandshakeStatus::NeedUnwrap;
    }
    if mem::replace(&mut self.has_reported_session, true) {
      TlsHandshakeStatus::NotHandshaking
    } else {
      TlsHandshakeStatus::Finished
    }
  }

  /// How much of `source` belongs to the current record, or `None` when its header is not complete.
  fn next_part(&mut self, source: &[u8]) -> Option<usize> {
    let length = source.first_chunk::<{ TlsRecordPart::HEADER }>().map(|header| [header[3], header[4]]);
    let part = TlsRecordPart::next(self.record_left, length, source.len())?;
    self.record_left = part.left();
    Some(part.taken())
  }

  /// Decrypts `ciphertext`. Plaintext leaves only once the session is there, for the verifier to judge.
  fn receive(&mut self, ciphertext: &[u8], destination: &mut Vec<u8>) -> Result<(), TlsError> {
    if self.has_reported_session {
      destination.append(&mut self.early);
      return self.processor.receive(ciphertext, destination);
    }
    self.processor.receive(ciphertext, &mut self.early)?;
    if self.processor.session().is_some() && !self.processor.is_inbound_done() {
      destination.append(&mut self.early);
    }
    Ok(())
  }

  /// What the record that has just been read means for the stage (`TlsGraphStage.scala:341-347`, `511-544`).
  fn status_after_record(&mut self) -> (TlsEngineStatus, TlsHandshakeStatus) {
    if self.processor.is_inbound_done() {
      (TlsEngineStatus::Closed, self.handshake_status())
    } else {
      (TlsEngineStatus::Ok, self.status_after_call())
    }
  }

  /// Whether the peer has closed its side and still waits for our `close_notify`.
  fn owes_answer(&self) -> bool {
    self.processor.is_inbound_done() && !self.is_outbound_closed && !self.has_failed
  }
}

impl TlsEnginePort for TlsRecordFeeder {
  fn begin_handshake(&mut self) -> Result<(), PortIoError> {
    self.collect_pending()
  }

  fn wrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError> {
    if source.is_empty() && self.owes_answer() {
      self.close_outbound();
    }
    let consumed = source.len().min(MAX_PLAINTEXT);
    if consumed > 0 {
      self.processor.send(&source[..consumed]).map_err(|error| engine_error(&error))?;
    }
    self.collect_pending()?;
    let produced = self.pending.len();
    destination.append(&mut self.pending);
    let status = if self.is_outbound_closed { TlsEngineStatus::Closed } else { TlsEngineStatus::Ok };
    let handshake_status = if self.has_failed { TlsHandshakeStatus::NotHandshaking } else { self.status_after_call() };
    Ok(TlsEngineResult { status, handshake_status, bytes_consumed: consumed, bytes_produced: produced })
  }

  fn unwrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError> {
    let Some(consumed) = self.next_part(source) else {
      return Ok(TlsEngineResult {
        status: TlsEngineStatus::BufferUnderflow,
        handshake_status: self.handshake_status(),
        bytes_consumed: 0,
        bytes_produced: 0,
      });
    };
    let before = destination.len();
    let received = self.receive(&source[..consumed], destination);
    // The alert for a record that was refused, too.
    let collected = self.collect_pending();
    if let Err(error) = received {
      self.has_failed = true;
      return Err(engine_error(&error));
    }
    collected?;
    let (status, handshake_status) = self.status_after_record();
    Ok(TlsEngineResult {
      status,
      handshake_status,
      bytes_consumed: consumed,
      bytes_produced: destination.len() - before,
    })
  }

  fn handshake_status(&self) -> TlsHandshakeStatus {
    if !self.pending.is_empty() || self.owes_answer() {
      TlsHandshakeStatus::NeedWrap
    } else if self.has_reported_session {
      TlsHandshakeStatus::NotHandshaking
    } else {
      TlsHandshakeStatus::NeedUnwrap
    }
  }

  fn session(&self) -> Option<TlsSession> {
    self.processor.session().map(|session| TlsSession {
      protocol: session.protocol().into(),
      cipher_suite: session.cipher_suite().into(),
      peer_certificates: session.peer_certificates().to_vec(),
    })
  }

  fn close_inbound(&mut self) -> Result<(), PortIoError> {
    if self.processor.is_inbound_done() {
      Ok(())
    } else {
      Err(PortIoError::new(IoErrorKind::Closed, "closing inbound before receiving peer's close_notify"))
    }
  }

  fn close_outbound(&mut self) {
    // The alert is the last word of an engine that has failed.
    if !self.has_failed && !mem::replace(&mut self.is_outbound_closed, true) {
      self.processor.close_outbound();
      // `close_notify` waits to be sent now. An engine that cannot make it has nothing more to say.
      self.has_failed = self.collect_pending().is_err();
    }
  }

  fn is_inbound_done(&self) -> bool {
    self.processor.is_inbound_done()
  }

  fn is_outbound_done(&self) -> bool {
    self.has_failed || (self.is_outbound_closed && self.pending.is_empty())
  }
}
