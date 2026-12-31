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

//! The engines of [`SslSettings`] on loopback sockets (`ConfigSSLEngineProvider.scala:153-171`, and the hostname
//! cases of `TlsTcpSpec.scala:160-229`).

use std::{env, sync::Arc, thread, time::Duration};

use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, StdTcpListener, TcpBindConfig, TcpTransportError},
  tls::{RustlsEngineProvider, SslCredentials, SslSettings, StdTlsHandshake},
  RecordingFlightRecorder, TransportKind,
};
use fraktor_remote_port::{
  tls::{RemoteTlsEnginePort, TlsError, TlsSession},
  RemoteTransportPort,
};
use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use rustls::{
  crypto::{ring, CryptoProvider},
  pki_types::PrivateKeyDer,
  RootCertStore,
};

const HOSTNAME: &str = "localhost";

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|text| text.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor >= 1.0).unwrap_or(1.0))
}

fn cryptography() -> CryptoProvider {
  #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
  ring::default_provider()
}

struct Authority {
  certificate: Certificate,
  key: KeyPair,
}

impl Authority {
  fn new(name: &str) -> Self {
    let key = KeyPair::generate().expect("key");
    let mut params = CertificateParams::default();
    params.distinguished_name.push(DnType::CommonName, name);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    Self { certificate: params.self_signed(&key).expect("authority"), key }
  }

  /// A node with a certificate of this authority for `name`, which trusts the authority `trusted`.
  fn node(&self, name: &str, trusted: &Self) -> SslCredentials {
    let key = KeyPair::generate().expect("key");
    let params = CertificateParams::new(vec![name.to_owned()]).expect("a valid name");
    let certificate = params.signed_by(&key, &self.certificate, &self.key).expect("certificate");
    let mut roots = RootCertStore::empty();
    roots.add(trusted.certificate.der().clone()).expect("root");
    SslCredentials {
      certificate_chain: vec![certificate.der().clone()],
      private_key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
      trusted: Arc::new(roots),
    }
  }
}

/// The engines of `settings`. Every session that they accept has to be of the protocol and of a cipher suite of
/// the settings.
fn engines(settings: &SslSettings, credentials: &SslCredentials) -> Arc<dyn RemoteTlsEnginePort> {
  let recorder = RecordingFlightRecorder::new();
  let provider = RustlsEngineProvider::from_settings(settings, credentials, &cryptography(), &recorder);
  let state = if settings.hostname_verification { "enabled" } else { "disabled" };
  assert_eq!(recorder.events(), [format!("tls_hostname_verification:{state}")]);
  let wanted = settings.clone();
  let check = move |_: &str, session: &TlsSession| {
    let is_wanted = session.protocol() == wanted.protocol
      && wanted.enabled_algorithms.iter().any(|name| name == session.cipher_suite());
    is_wanted.then_some(()).ok_or_else(|| TlsError::SessionRefused(format!("{session:?}")))
  };
  Arc::new(provider.expect("valid settings").with_client_verifier(check.clone()).with_server_verifier(check))
}

type Outcome = Result<(), TcpTransportError>;

/// Connects a client to a server on a loopback socket, and returns how the handshake ends on both sides.
fn handshake(client: &Arc<dyn RemoteTlsEnginePort>, server: Arc<dyn RemoteTlsEnginePort>) -> (Outcome, Outcome) {
  let config = TcpBindConfig::new("127.0.0.1", 0).with_transport(TransportKind::ArteryTlsTcp);
  let listener = StdTcpListener::bind(&config, &RecordingFlightRecorder::new()).expect("loopback bind succeeds");
  let address = listener.local_addr();
  let complete = |handshake: StdTlsHandshake| {
    handshake.set_read_timeout(Some(dilated(Duration::from_secs(10))))?;
    handshake.complete()
  };
  let accepting = thread::spawn(move || listener.accept_tls(&server).and_then(complete));
  let connected = StdTcpConnection::connect_tls(address, HOSTNAME, &config, client).and_then(complete);
  let accepted = accepting.join().expect("the server ends");
  // Both sides have ended their handshake, so neither sees the other one close.
  let close = |mut connection: StdTcpConnection| connection.close();
  (connected.map(close), accepted.map(close))
}

fn assert_refused(outcome: &Outcome, reason: &str) {
  assert!(
    matches!(outcome, Err(TcpTransportError::Tls(TlsError::Failed(text))) if text.contains(reason)),
    "{outcome:?}"
  );
}

fn verifying(hostname_verification: bool) -> SslSettings {
  SslSettings { hostname_verification, ..SslSettings::default() }
}

#[test]
fn hostname_verification_accepts_the_matching_hostname() {
  let authority = Authority::new("trusted");
  let engines = engines(&verifying(true), &authority.node(HOSTNAME, &authority));
  let (client, server) = handshake(&engines, Arc::clone(&engines));
  assert_eq!((client, server), (Ok(()), Ok(())));
}

#[test]
fn hostname_verification_refuses_another_hostname() {
  let authority = Authority::new("trusted");
  let engines = engines(&verifying(true), &authority.node("other.example.com", &authority));
  let (client, server) = handshake(&engines, Arc::clone(&engines));
  assert_refused(&client, "not valid for name");
  assert_refused(&server, "alert");
}

/// `hostname-verification = off` is the default (`reference.conf:1259`).
#[test]
fn another_hostname_is_accepted_by_default() {
  let authority = Authority::new("trusted");
  for (protocol, algorithm) in [
    ("TLSv1.3", "TLS_AES_128_GCM_SHA256"),
    ("TLSv1.3", "TLS_AES_256_GCM_SHA384"),
    ("TLSv1.2", "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"),
  ] {
    let (protocol, enabled_algorithms) = (protocol.to_owned(), vec![algorithm.to_owned()]);
    let settings = SslSettings { protocol, enabled_algorithms, ..SslSettings::default() };
    let engines = engines(&settings, &authority.node("other.example.com", &authority));
    let (client, server) = handshake(&engines, Arc::clone(&engines));
    assert_eq!((client, server), (Ok(()), Ok(())), "{algorithm}");
  }
}

/// Every combination of the two checks with a server and a client that pass them or not. Without hostname
/// verification, the trust managers still judge the server, and without mutual authentication nobody judges the
/// client (`ConfigSSLEngineProvider.scala:157-168`).
#[test]
fn every_combination_of_checks_and_certificates_ends_as_in_pekko() {
  let (authority, stranger) = (Authority::new("trusted"), Authority::new("stranger"));
  for case in 0_u8..32 {
    let [verifies, mutual, is_named, is_server_trusted, is_client_trusted] =
      [1, 2, 4, 8, 16].map(|bit| case & bit != 0);
    let settings = SslSettings { require_mutual_authentication: mutual, ..verifying(verifies) };
    let issuer = |is_trusted| if is_trusted { &authority } else { &stranger };
    let server_name = if is_named { HOSTNAME } else { "other.example.com" };
    let server = engines(&settings, &issuer(is_server_trusted).node(server_name, &authority));
    let client = engines(&settings, &issuer(is_client_trusted).node("client.example.com", &authority));
    let (client, server) = handshake(&client, server);
    if !is_server_trusted {
      assert_refused(&client, "UnknownIssuer");
      assert_refused(&server, "alert");
    } else if verifies && !is_named {
      assert_refused(&client, "not valid for name");
      assert_refused(&server, "alert");
    } else {
      // With TLSv1.3, the client learns only at its next read that the server refused it.
      assert_eq!(client, Ok(()), "case {case}");
      if mutual && !is_client_trusted {
        assert_refused(&server, "UnknownIssuer");
      } else {
        assert_eq!(server, Ok(()), "case {case}");
      }
    }
  }
}

/// "fail fast when keystore cannot be loaded" (`ArteryConfigSSLEngineProviderSpec.scala:37-41`), with a key that
/// is not one.
#[test]
fn an_unusable_key_is_refused_at_once() {
  let authority = Authority::new("trusted");
  let credentials =
    SslCredentials { private_key: PrivateKeyDer::Pkcs8(vec![0].into()), ..authority.node(HOSTNAME, &authority) };
  let recorder = RecordingFlightRecorder::new();
  let provider = RustlsEngineProvider::from_settings(&SslSettings::default(), &credentials, &cryptography(), &recorder);
  assert!(matches!(provider, Err(TlsError::Failed(_))), "{provider:?}");
  assert!(recorder.events().is_empty());
}
