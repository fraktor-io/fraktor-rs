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

//! The verdict on the session of a TLS stage, and what the peer hears of a failure.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{error::StreamError, io::tls::TlsClosing};
use fraktor_stream_port::tls::{TlsEngineStatus, TlsHandshakeStatus};

use crate::io_tls_mbt_test::{Harness, Unwrap, CIPHER_SOURCE, OUT, TLS};

fn assert_refused(harness: &Harness, refusal: &StreamError) {
  let (cipher, plain) = (harness.cipher.lock().expect("probe"), harness.plain.lock().expect("probe"));
  for record in [&cipher, &plain] {
    assert!(record.failure.as_ref().is_some_and(|failure| failure.same_instance(refusal)), "{:?}", record.failure);
  }
  assert_eq!((cipher.ciphertext, plain.plaintext.len()), (0, 0), "nothing passes a refused session");
}

/// `TlsSpec.scala:510-532`: the transport fails with the very error of the verifier.
#[test]
fn tls_stage_aborts_the_transport_when_session_verification_fails() {
  let refusal = StreamError::from_message("session verification failed");
  let verdict = refusal.clone();
  let mut harness = Harness::with_verifier(TlsClosing::IgnoreBoth, move |_| Err(verdict.clone()));
  harness.receive(Unwrap::Finished);
  assert_refused(&harness, &refusal);
  assert!(harness.seen().stage_closed);
}

/// `TlsGraphStage.scala:451-452`: a wrap that finishes the handshake keeps the last flight back.
#[test]
fn tls_stage_keeps_the_last_flight_of_a_refused_session() {
  let refusal = StreamError::from_message("session verification failed");
  let verdict = refusal.clone();
  let mut harness = Harness::with_verifier(TlsClosing::IgnoreBoth, move |_| Err(verdict.clone()));
  harness.engine.lock().expect("probe").wrap_finishes = true;
  harness.receive(Unwrap::NeedWrap);
  assert_refused(&harness, &refusal);
}

#[test]
fn tls_stage_shows_the_verifier_the_session_of_the_engine_once() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let record = seen.clone();
  let mut harness = Harness::with_verifier(TlsClosing::EagerClose, move |session| {
    record.lock().expect("probe").push(session.protocol.clone());
    Ok(())
  });
  harness.receive(Unwrap::Finished);
  harness.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking));
  assert_eq!(harness.seen().plaintext, 1);
  assert_eq!(*seen.lock().expect("probe"), ["TLSv1.3"]);
}

/// `TlsGraphStage.scala:387-393`, `719-745`: the peer gets the alert, and the plaintext side the failure.
#[test]
fn tls_stage_sends_the_alert_of_an_engine_failure() {
  let mut harness = Harness::new(TlsClosing::IgnoreBoth);
  harness.engine.lock().expect("probe").refuses_records = true;
  harness.on_probe(CIPHER_SOURCE, |cx| {
    cx.push(OUT, ByteString::from_array(b"r", 0, 1)).expect("the stage asks for a record");
  });
  let (cipher, plain) = (harness.cipher.lock().expect("probe"), harness.plain.lock().expect("probe"));
  assert_eq!((cipher.ciphertext, cipher.completed, cipher.failed), (1, true, false));
  assert!(plain.failure.as_ref().is_some_and(|failure| failure.to_string().contains("certificate_unknown")));
  assert!(harness.graph.stage(TLS).is_finalized());
  assert_eq!(harness.engine.lock().expect("probe").drops, 1);
}
