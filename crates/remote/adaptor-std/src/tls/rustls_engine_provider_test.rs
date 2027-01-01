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

//! A node that shows one certificate as a server and another one as a client. Each side judges its peers by the
//! certificate that it shows itself, as the context and the verifier of Pekko come from one certificate
//! (`RotatingKeysSSLEngineProvider.scala:108-119`).

use std::sync::Arc;

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor, TlsSession};
use rustls::crypto::{ring, CryptoProvider};

use super::{
  super::tls_resources_test::Authority, client_config, server_config, PeerSubjectVerifier, RustlsEngineProvider,
  SslCredentials, SslSettings,
};
use crate::RecordingFlightRecorder;

/// The name in the certificate that the node shows to the peers that connect to it.
const INBOUND: &str = "inbound.example.com";
/// The name in the certificate that the node shows to the peers it connects to.
const OUTBOUND: &str = "outbound.example.com";

fn cryptography() -> CryptoProvider {
  #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
  ring::default_provider()
}

/// The node under test, with a certificate for each of its sides.
fn node(authority: &Authority) -> RustlsEngineProvider {
  let (server, client) = (authority.issue(INBOUND), authority.issue(OUTBOUND));
  let (settings, cryptography) = (SslSettings::default(), Arc::new(cryptography()));
  let version = settings.protocol_version().expect("a known protocol");
  let verifier = |own: &SslCredentials| PeerSubjectVerifier::new(&own.certificate_chain[0]).expect("a certificate");
  RustlsEngineProvider::new(
    Arc::new(server_config(&settings, &server, &cryptography, version).expect("server")),
    Arc::new(client_config(&settings, &client, &cryptography, version).expect("client")),
  )
  .with_peer_subject_verifiers(verifier(&server), verifier(&client))
}

/// A peer that the authority of the node has signed, without a verifier of its own.
fn peer(authority: &Authority, name: &str) -> RustlsEngineProvider {
  let (settings, recorder) = (SslSettings::default(), RecordingFlightRecorder::new());
  RustlsEngineProvider::from_settings(&settings, &authority.issue(name), &cryptography(), &recorder).expect("a peer")
}

/// Hands over what `from` has to send.
fn pass(from: &mut dyn TlsRecordProcessor, to: &mut dyn TlsRecordProcessor) {
  let (mut ciphertext, mut plaintext) = (Vec::new(), Vec::new());
  from.take_ciphertext(&mut ciphertext).expect("ciphertext");
  to.receive(&ciphertext, &mut plaintext).expect("the peer takes it");
}

/// The sessions of the client and of the server after a handshake, which checks the signature of the authority on
/// both certificates.
fn handshake(client: &RustlsEngineProvider, server: &RustlsEngineProvider) -> [TlsSession; 2] {
  let mut client = client.create_client_processor("localhost", 0).expect("client");
  let mut server = server.create_server_processor("localhost", 0).expect("server");
  for _ in 0..2 {
    pass(client.as_mut(), server.as_mut());
    pass(server.as_mut(), client.as_mut());
  }
  [client.session().expect("a session of the client"), server.session().expect("a session of the server")]
}

/// What the node says to a client that shows a certificate with the name `peer_name`.
fn inbound(peer_name: &str) -> Result<(), TlsError> {
  let authority = Authority::new();
  let node = node(&authority);
  let [_, session] = handshake(&peer(&authority, peer_name), &node);
  node.verify_server_session("localhost", &session)
}

/// What the node says to a server that shows a certificate with the name `peer_name`.
fn outbound(peer_name: &str) -> Result<(), TlsError> {
  let authority = Authority::new();
  let node = node(&authority);
  let [session, _] = handshake(&node, &peer(&authority, peer_name));
  node.verify_client_session("localhost", &session)
}

fn refused(peer: &str, own: &str) -> Result<(), TlsError> {
  let reason = format!("None of the peer subject names [{peer}] were in local subject names [{own}]");
  Err(TlsError::SessionRefused(reason))
}

#[test]
fn an_inbound_peer_with_a_name_of_the_server_certificate_is_accepted() {
  assert_eq!(inbound(INBOUND), Ok(()));
}

#[test]
fn an_inbound_peer_with_only_a_name_of_the_client_certificate_is_refused() {
  assert_eq!(inbound(OUTBOUND), refused(OUTBOUND, INBOUND));
}

#[test]
fn an_outbound_peer_with_a_name_of_the_client_certificate_is_accepted() {
  assert_eq!(outbound(OUTBOUND), Ok(()));
}

#[test]
fn an_outbound_peer_with_only_a_name_of_the_server_certificate_is_refused() {
  assert_eq!(outbound(INBOUND), refused(INBOUND, OUTBOUND));
}
