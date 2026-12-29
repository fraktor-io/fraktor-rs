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

//! `PeerSubjectVerifierSpec.scala`.

use std::slice;

use fraktor_remote_port::tls::{TlsError, TlsSession};
use rcgen::DnValue;
use rustls::pki_types::CertificateDer;

use super::{
  super::tls_resources_test::{certificate, load_cert},
  PeerSubjectVerifier,
};

/// `inMemSession` (`PeerSubjectVerifierSpec.scala:50-74`), for a peer that shows these certificates.
fn in_mem_session(peer_certificates: &[CertificateDer<'_>]) -> TlsSession {
  let certificates = peer_certificates.iter().map(|certificate| certificate.to_vec()).collect();
  TlsSession::new("TLSv1.3".to_owned(), "TLS_AES_128_GCM_SHA256".to_owned(), certificates)
}

fn verifier(resource: &str) -> PeerSubjectVerifier {
  PeerSubjectVerifier::new(&load_cert(resource)).expect("a certificate that can be read")
}

/// "accept a peer when both peers have the same subject name" (`PeerSubjectVerifierSpec.scala:29-39`).
#[test]
fn accept_a_peer_when_both_peers_have_the_same_subject_name() {
  let example_one = verifier("/ssl/one.example.com.crt");
  let example_two = load_cert("/ssl/two.example.com.crt");
  // Both certificates have `example.com` among their subject alternative names.
  assert_eq!(example_one.verify(&in_mem_session(&[example_two])), Ok(()));
}

#[test]
fn a_universal_string_common_name_matches_the_same_utf8_name() {
  let name = "node-\u{65E5}\u{1F30D}";
  let local = PeerSubjectVerifier::new(&certificate(name, &[])).expect("local certificate");
  let peer = certificate(DnValue::UniversalString(name.try_into().expect("valid UniversalString")), &[]);
  assert_eq!(local.verify(&in_mem_session(&[peer])), Ok(()));
}

/// "reject a peer when peers don't have the same subject name" (`PeerSubjectVerifierSpec.scala:41-47`).
#[test]
fn reject_a_peer_when_peers_dont_have_the_same_subject_name() {
  let client = verifier("/ssl/island.example.com.crt");
  let example_two = load_cert("/ssl/two.example.com.crt");
  let reason = "None of the peer subject names [example.com, two.example.com] were in local subject names \
                [island.example.com]";
  let refusal = Err(TlsError::SessionRefused(reason.to_owned()));
  assert_eq!(client.verify(&in_mem_session(slice::from_ref(&example_two))), refusal);
  // Only the certificate of the peer itself counts, not those of its authorities (`SessionVerifier.scala:64`).
  assert_eq!(client.verify(&in_mem_session(&[example_two, load_cert("/ssl/island.example.com.crt")])), refusal);
}

/// `verifyPeerCertificates` throws for both (`SessionVerifier.scala:61-67`).
#[test]
fn fail_for_a_peer_without_a_certificate_that_can_be_read() {
  let verifier = verifier("/ssl/one.example.com.crt");
  let failure = Err(TlsError::Failed("No peer certificates".to_owned()));
  assert_eq!(verifier.verify(&in_mem_session(&[])), failure);
  assert!(matches!(verifier.verify(&in_mem_session(&[vec![0].into()])), Err(TlsError::Failed(_))));
  assert!(matches!(PeerSubjectVerifier::new(&vec![0].into()), Err(TlsError::Failed(_))));
}
