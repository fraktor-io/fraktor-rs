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

use alloc::{boxed::Box, string::String, vec, vec::Vec};

// The linked boundary symbols of the stream runtime.
use fraktor_remote_port::tls::{TlsError, TlsRecordProcessor, TlsSession};
use fraktor_remote_testkit as _;
use fraktor_stream_port::tls::{TlsEnginePort, TlsEngineStatus, TlsHandshakeStatus};

use super::TlsRecordFeeder;

/// Decrypts a record to its body. A body `!` ends the handshake with an answer, `~` ends it without one, `.` is
/// `close_notify`, and `?` is refused with an alert.
#[derive(Default)]
struct ScriptedProcessor {
  session: Option<TlsSession>,
  outgoing: Vec<u8>,
  closed: bool,
  peer_closed: bool,
}

impl TlsRecordProcessor for ScriptedProcessor {
  fn receive(&mut self, ciphertext: &[u8], plaintext: &mut Vec<u8>) -> Result<(), TlsError> {
    match ciphertext {
      | [_, _, _, _, _, b'!'] => {
        self.session = Some(TlsSession::new("TLSv1.3".into(), "suite".into(), Vec::new()));
        self.outgoing.extend(b"finished");
      },
      | [_, _, _, _, _, b'~'] => self.session = Some(TlsSession::new("TLSv1.2".into(), "suite".into(), Vec::new())),
      | [_, _, _, _, _, b'.'] => self.peer_closed = true,
      | [_, _, _, _, _, b'?'] => {
        self.outgoing.extend(b"alert");
        return Err(TlsError::Failed(String::from("bad record")));
      },
      | bytes => plaintext.extend(bytes),
    }
    Ok(())
  }

  fn send(&mut self, plaintext: &[u8]) -> Result<(), TlsError> {
    self.outgoing.extend(plaintext);
    Ok(())
  }

  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError> {
    ciphertext.append(&mut self.outgoing);
    Ok(())
  }

  fn session(&self) -> Option<TlsSession> {
    self.session.clone()
  }

  fn close_outbound(&mut self) {
    self.closed = true;
    self.outgoing.extend(b"close");
  }

  fn is_inbound_done(&self) -> bool {
    self.peer_closed
  }
}

fn record(body: &[u8]) -> Vec<u8> {
  let length = u16::try_from(body.len()).expect("a short record").to_be_bytes();
  [&[23, 3, 3, length[0], length[1]], body].concat()
}

fn feeder() -> TlsRecordFeeder {
  TlsRecordFeeder::new(Box::new(ScriptedProcessor::default()))
}

fn open_feeder() -> TlsRecordFeeder {
  let mut feeder = feeder();
  feeder.unwrap(&record(b"!"), &mut Vec::new()).expect("a handshake record");
  feeder.wrap(&[], &mut Vec::new()).expect("the answer");
  feeder
}

#[test]
fn takes_one_record_of_many_at_a_time() {
  let mut feeder = open_feeder();
  let (first, second) = (record(b"one"), record(b"second"));
  let (both, mut plaintext) = ([first.as_slice(), &second].concat(), Vec::new());
  let result = feeder.unwrap(&both, &mut plaintext).expect("the first record");
  assert_eq!((result.bytes_consumed, result.bytes_produced), (first.len(), first.len()));
  let result = feeder.unwrap(&both[first.len()..], &mut plaintext).expect("the second record");
  assert_eq!((result.bytes_consumed, plaintext), (second.len(), both));
}

#[test]
fn waits_for_the_header_and_passes_the_rest_as_it_comes() {
  let mut feeder = open_feeder();
  let (bytes, mut plaintext) = (record(b"body"), Vec::new());
  let result = feeder.unwrap(&bytes[..4], &mut plaintext).expect("a part of the header");
  assert_eq!((result.status, result.bytes_consumed), (TlsEngineStatus::BufferUnderflow, 0));
  let result = feeder.unwrap(&bytes[..6], &mut plaintext).expect("a part of the body");
  assert_eq!((result.status, result.bytes_consumed), (TlsEngineStatus::Ok, 6));
  // The next record begins behind the rest of this one.
  let rest = [&bytes[6..], &record(b"next")].concat();
  let result = feeder.unwrap(&rest, &mut plaintext).expect("the rest of the body");
  assert_eq!((result.bytes_consumed, plaintext), (3, bytes));
}

#[test]
fn reports_the_end_of_the_handshake_once_and_behind_its_last_flight() {
  let mut feeder = feeder();
  assert_eq!(feeder.handshake_status(), TlsHandshakeStatus::NeedUnwrap);
  let result = feeder.unwrap(&record(b"!"), &mut Vec::new()).expect("a handshake record");
  assert_eq!(result.handshake_status, TlsHandshakeStatus::NeedWrap);
  let mut flight = Vec::new();
  let result = feeder.wrap(&[], &mut flight).expect("the last flight");
  assert_eq!((result.handshake_status, flight), (TlsHandshakeStatus::Finished, b"finished".to_vec()));
  let result = feeder.wrap(b"x", &mut Vec::new()).expect("plaintext");
  assert_eq!((result.handshake_status, result.bytes_consumed), (TlsHandshakeStatus::NotHandshaking, 1));
}

#[test]
fn wraps_no_more_than_one_record_at_a_time() {
  let mut feeder = open_feeder();
  let (plaintext, mut ciphertext) = (vec![7; (1 << 14) + 1], Vec::new());
  let result = feeder.wrap(&plaintext, &mut ciphertext).expect("a full record");
  assert_eq!((result.bytes_consumed, ciphertext.len()), (1 << 14, 1 << 14));
}

#[test]
fn keeps_the_alert_of_a_refused_record() {
  let mut feeder = open_feeder();
  let error = feeder.unwrap(&record(b"?"), &mut Vec::new()).expect_err("a bad record");
  assert!(error.message().contains("bad record"), "{error:?}");
  // The alert is the last word: a close adds nothing to it.
  feeder.close_outbound();
  let mut alert = Vec::new();
  let result = feeder.wrap(&[], &mut alert).expect("the alert");
  assert_eq!((alert, result.handshake_status), (b"alert".to_vec(), TlsHandshakeStatus::NotHandshaking));
  assert!(feeder.is_outbound_done());
}

#[test]
fn closes_the_outbound_side_once() {
  let mut feeder = open_feeder();
  assert!(!feeder.is_outbound_done());
  feeder.close_outbound();
  feeder.close_outbound();
  assert_eq!(feeder.handshake_status(), TlsHandshakeStatus::NeedWrap);
  assert!(!feeder.is_outbound_done(), "`close_notify` still waits to be sent");
  let mut last = Vec::new();
  let result = feeder.wrap(&[], &mut last).expect("the close");
  assert_eq!((last, result.status), (b"close".to_vec(), TlsEngineStatus::Closed));
  assert!(feeder.is_outbound_done());
}

/// `TlsGraphStage.scala:341-347`, `540-544`: the end of the peer is `CLOSED`, and asks for the answer once.
#[test]
fn reports_the_close_notify_of_the_peer() {
  let mut feeder = open_feeder();
  assert!(!feeder.is_inbound_done());
  let closed = record(b".");
  let result = feeder.unwrap(&closed, &mut Vec::new()).expect("the end of the peer");
  assert_eq!((result.status, result.handshake_status), (TlsEngineStatus::Closed, TlsHandshakeStatus::NeedWrap));
  assert!(feeder.is_inbound_done() && !feeder.is_outbound_done());
  // Accepted plaintext goes out before the answer.
  let mut sent = Vec::new();
  feeder.wrap(b"rest", &mut sent).expect("plaintext");
  assert_eq!(feeder.handshake_status(), TlsHandshakeStatus::NeedWrap, "the answer is still owed");
  let result = feeder.wrap(&[], &mut sent).expect("the answer");
  assert_eq!((result.status, sent), (TlsEngineStatus::Closed, b"restclose".to_vec()));
  assert!(feeder.is_outbound_done());
  let result = feeder.unwrap(&closed, &mut Vec::new()).expect("nothing more");
  assert_eq!((result.status, result.handshake_status), (TlsEngineStatus::Closed, TlsHandshakeStatus::NotHandshaking));
}

/// Plaintext of an engine that decrypts during the handshake, such as early data, comes with the session only.
#[test]
fn keeps_plaintext_back_until_there_is_a_session() {
  for (end, status) in [(b"!", TlsHandshakeStatus::NeedWrap), (b"~", TlsHandshakeStatus::Finished)] {
    let (mut feeder, early, mut plaintext) = (feeder(), record(b"early"), Vec::new());
    let result = feeder.unwrap(&early, &mut plaintext).expect("early data");
    assert_eq!((result.handshake_status, result.bytes_produced), (TlsHandshakeStatus::NeedUnwrap, 0));
    assert!(plaintext.is_empty(), "no verifier has seen a session");
    let result = feeder.unwrap(&record(end), &mut plaintext).expect("the end of the handshake");
    assert_eq!((result.handshake_status, result.bytes_produced), (status, early.len()));
    assert_eq!(plaintext, early);
  }
}
