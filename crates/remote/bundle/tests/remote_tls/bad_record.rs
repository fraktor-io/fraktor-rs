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

//! A record on its way that the receiver cannot decrypt, and an alert that the sockets cannot hold.

use std::{
  mem,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
};

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor, TlsSession};
use tokio::sync::Notify;

use super::session::Engines;

/// More than the buffers of both sockets hold.
const HELD_UP: usize = 64 * 1024 * 1024;

/// Damages what one side sends, once it is armed. The engines of both sides stay the real ones.
#[derive(Clone, Default)]
pub(crate) struct BadRecord {
  armed: Arc<AtomicBool>,
  answered: Arc<Notify>,
}

impl BadRecord {
  /// The next record of the sender is a bad one.
  pub(crate) fn arm(&self) {
    self.armed.store(true, Ordering::SeqCst);
  }

  /// Waits until the receiver has taken its alert for the bad record.
  pub(crate) async fn is_answered(&self) {
    self.answered.notified().await;
  }

  /// `engines` whose client sends the bad record, and whose server answers it with an alert that is held up.
  pub(crate) fn between(&self, engines: &Engines) -> Engines {
    Arc::new(BadRecordEngines { engines: Arc::clone(engines), bad_record: self.clone() })
  }
}

struct BadRecordEngines {
  engines: Engines,
  bad_record: BadRecord,
}

impl RemoteTlsEnginePort for BadRecordEngines {
  fn create_server_processor(&self, hostname: &str, port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
    let processor = self.engines.create_server_processor(hostname, port)?;
    Ok(Box::new(Receiver { processor, bad_record: self.bad_record.clone(), has_failed: false }))
  }

  fn create_client_processor(&self, hostname: &str, port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
    let processor = self.engines.create_client_processor(hostname, port)?;
    Ok(Box::new(Sender { processor, bad_record: self.bad_record.clone() }))
  }

  fn verify_client_session(&self, hostname: &str, session: &TlsSession) -> Result<(), TlsError> {
    self.engines.verify_client_session(hostname, session)
  }

  fn verify_server_session(&self, hostname: &str, session: &TlsSession) -> Result<(), TlsError> {
    self.engines.verify_server_session(hostname, session)
  }
}

struct Sender {
  processor: Box<dyn TlsRecordProcessor>,
  bad_record: BadRecord,
}

impl TlsRecordProcessor for Sender {
  fn receive(&mut self, ciphertext: &[u8], plaintext: &mut Vec<u8>) -> Result<(), TlsError> {
    self.processor.receive(ciphertext, plaintext)
  }

  fn send(&mut self, plaintext: &[u8]) -> Result<(), TlsError> {
    self.processor.send(plaintext)
  }

  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError> {
    let start = ciphertext.len();
    self.processor.take_ciphertext(ciphertext)?;
    if self.bad_record.armed.load(Ordering::SeqCst) {
      // The last byte belongs to the authentication tag.
      if let Some(byte) = ciphertext[start..].last_mut() {
        *byte ^= 1;
      }
    }
    Ok(())
  }

  fn session(&self) -> Option<TlsSession> {
    self.processor.session()
  }

  fn close_outbound(&mut self) {
    self.processor.close_outbound();
  }

  fn is_inbound_done(&self) -> bool {
    self.processor.is_inbound_done()
  }
}

struct Receiver {
  processor: Box<dyn TlsRecordProcessor>,
  bad_record: BadRecord,
  has_failed: bool,
}

impl TlsRecordProcessor for Receiver {
  fn receive(&mut self, ciphertext: &[u8], plaintext: &mut Vec<u8>) -> Result<(), TlsError> {
    let received = self.processor.receive(ciphertext, plaintext);
    self.has_failed = received.is_err() && self.bad_record.armed.load(Ordering::SeqCst);
    received
  }

  fn send(&mut self, plaintext: &[u8]) -> Result<(), TlsError> {
    self.processor.send(plaintext)
  }

  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError> {
    self.processor.take_ciphertext(ciphertext)?;
    if mem::take(&mut self.has_failed) {
      ciphertext.extend_from_slice(&vec![0; HELD_UP]);
      self.bad_record.answered.notify_one();
    }
    Ok(())
  }

  fn session(&self) -> Option<TlsSession> {
    self.processor.session()
  }

  fn close_outbound(&mut self) {
    self.processor.close_outbound();
  }

  fn is_inbound_done(&self) -> bool {
    self.processor.is_inbound_done()
  }
}
