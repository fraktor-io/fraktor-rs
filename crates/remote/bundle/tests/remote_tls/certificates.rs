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

//! The certificates of the test nodes, all made for the run.

use std::sync::Arc;

use rcgen::{date_time_ymd, BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use rustls::{
  crypto::{ring, CryptoProvider},
  pki_types::{CertificateDer, PrivateKeyDer},
  server::WebPkiClientVerifier,
  ClientConfig, RootCertStore, ServerConfig, SupportedProtocolVersion,
};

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

  fn issue(&self, params: CertificateParams) -> Identity {
    let key = KeyPair::generate().expect("key");
    let certificate = params.signed_by(&key, &self.certificate, &self.key).expect("certificate");
    Identity { certificate: certificate.der().clone(), key: key.serialize_der() }
  }
}

/// A certificate with its private key.
pub(crate) struct Identity {
  pub(crate) certificate: CertificateDer<'static>,
  key: Vec<u8>,
}

impl Identity {
  fn chain(&self) -> Vec<CertificateDer<'static>> {
    vec![self.certificate.clone()]
  }

  fn private_key(&self) -> PrivateKeyDer<'static> {
    PrivateKeyDer::Pkcs8(self.key.clone().into())
  }
}

fn crypto() -> Arc<CryptoProvider> {
  #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
  Arc::new(ring::default_provider())
}

fn named(name: &str) -> CertificateParams {
  CertificateParams::new(vec![name.to_owned()]).expect("a valid name")
}

/// A peer on this machine. The address is for a test whose listener is on IPv4 only, because `localhost` may be
/// `::1` first.
fn local() -> CertificateParams {
  CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).expect("valid names")
}

/// The identities of the tests. Every node trusts the same authority.
pub(crate) struct Certificates {
  roots: Arc<RootCertStore>,
  pub(crate) server: Identity,
  pub(crate) other_name: Identity,
  pub(crate) expired: Identity,
  pub(crate) client: Identity,
  /// From an authority that nobody trusts, with the right name.
  pub(crate) stranger: Identity,
}

impl Certificates {
  pub(crate) fn new() -> Self {
    let authority = Authority::new("trusted");
    let mut roots = RootCertStore::empty();
    roots.add(authority.certificate.der().clone()).expect("root");
    let mut expired = local();
    expired.not_after = date_time_ymd(2020, 1, 1);
    Self {
      server: authority.issue(local()),
      other_name: authority.issue(named("other.example.com")),
      expired: authority.issue(expired),
      client: authority.issue(named("client.example.com")),
      stranger: Authority::new("stranger").issue(local()),
      roots: Arc::new(roots),
    }
  }

  /// A server that asks every client for a certificate (`require-mutual-authentication = on`).
  pub(crate) fn server_config(&self, own: &Identity, version: &'static SupportedProtocolVersion) -> Arc<ServerConfig> {
    let provider = crypto();
    let clients = WebPkiClientVerifier::builder_with_provider(Arc::clone(&self.roots), Arc::clone(&provider));
    let config = ServerConfig::builder_with_provider(provider)
      .with_protocol_versions(&[version])
      .expect("version")
      .with_client_cert_verifier(clients.build().expect("verifier"))
      .with_single_cert(own.chain(), own.private_key());
    Arc::new(config.expect("server"))
  }

  /// A client that shows `own`, or no certificate.
  pub(crate) fn client_config(
    &self,
    own: Option<&Identity>,
    version: &'static SupportedProtocolVersion,
  ) -> Arc<ClientConfig> {
    let config = ClientConfig::builder_with_provider(crypto())
      .with_protocol_versions(&[version])
      .expect("version")
      .with_root_certificates(Arc::clone(&self.roots));
    Arc::new(match own {
      | Some(own) => config.with_client_auth_cert(own.chain(), own.private_key()).expect("client"),
      | None => config.with_no_client_auth(),
    })
  }
}
