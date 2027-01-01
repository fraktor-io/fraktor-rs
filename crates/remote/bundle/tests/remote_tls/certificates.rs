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

use fraktor_remote_adaptor_std::{
  tls::{RustlsEngineProvider, SslCredentials, SslSettings},
  RecordingFlightRecorder,
};
use fraktor_remote_domain::tls::DerElement;
use rcgen::{
  date_time_ymd, BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType, Ia5String, IsCa, KeyPair,
  SanType,
};
use rustls::{
  crypto::{ring, CryptoProvider, KeyProvider},
  pki_types::{CertificateDer, PrivateKeyDer},
  server::WebPkiClientVerifier,
  sign::{Signer, SigningKey},
  ClientConfig, Error, RootCertStore, ServerConfig, SignatureAlgorithm, SignatureScheme, SupportedProtocolVersion,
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

  /// The certificate with these common names in one relative distinguished name as its subject. rcgen gives every
  /// attribute a relative distinguished name of its own.
  fn reissue(&self, certificate: &[u8], common_names: &[String]) -> CertificateDer<'static> {
    /// Where the subject is in a `TBSCertificate` with a version (RFC 5280, 4.1).
    const SUBJECT: usize = 5;
    let parts = elements(content(certificate));
    let mut body: Vec<_> = elements(content(parts[0])).into_iter().map(<[u8]>::to_vec).collect();
    let attribute = |name: &String| der(0x30, &[&[0x06, 3, 0x55, 4, 3], &*der(0x0C, name.as_bytes())].concat());
    body[SUBJECT] = der(0x30, &der(0x31, &common_names.iter().map(attribute).collect::<Vec<_>>().concat()));
    let body = der(0x30, &body.concat());
    let key = PrivateKeyDer::Pkcs8(self.key.serialize_der().into());
    let key = crypto().key_provider.load_private_key(key).expect("the key of the authority");
    let signer = key.choose_scheme(&[SignatureScheme::ECDSA_NISTP256_SHA256]).expect("an ECDSA key");
    let signature = [&[0], &*signer.sign(&body).expect("a signature")].concat();
    der(0x30, &[&*body, parts[1], &der(0x03, &signature)].concat()).into()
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

/// The content of the element in DER at the start of `bytes`.
fn content(bytes: &[u8]) -> &[u8] {
  let element = DerElement::read(bytes).expect("an element in DER");
  &bytes[element.start..element.end]
}

/// The elements in DER that `bytes` consist of, each with its tag and length.
fn elements(mut bytes: &[u8]) -> Vec<&[u8]> {
  let mut elements = Vec::new();
  while !bytes.is_empty() {
    let (element, rest) = bytes.split_at(DerElement::read(bytes).expect("an element in DER").end);
    elements.push(element);
    bytes = rest;
  }
  elements
}

/// One element in DER.
fn der(tag: u8, content: &[u8]) -> Vec<u8> {
  let length = u16::try_from(content.len()).expect("a content below 64 KiB");
  let [high, low] = length.to_be_bytes();
  let head = match length {
    | 0..128 => vec![tag, low],
    | 128..256 => vec![tag, 0x81, low],
    | _ => vec![tag, 0x82, high, low],
  };
  [&head, content].concat()
}

fn crypto() -> Arc<CryptoProvider> {
  #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
  Arc::new(ring::default_provider())
}

/// Keys that fit no signature scheme. A client with such a key has no certificate to show to a server that asks.
#[derive(Debug)]
struct UnfitKeys;

impl KeyProvider for UnfitKeys {
  fn load_private_key(&self, _: PrivateKeyDer<'static>) -> Result<Arc<dyn SigningKey>, Error> {
    Ok(Arc::new(Self))
  }
}

impl SigningKey for UnfitKeys {
  fn choose_scheme(&self, _: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
    None
  }

  fn algorithm(&self) -> SignatureAlgorithm {
    SignatureAlgorithm::ECDSA
  }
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
  authority: Authority,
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
      authority,
    }
  }

  /// A new identity with these names. All common names are in one relative distinguished name. `uris` become
  /// alternative names that are no DNS names.
  pub(crate) fn issue(&self, common_names: &[String], dns_names: &[String], uris: &[String]) -> Identity {
    let mut params = CertificateParams::new(dns_names).expect("valid names");
    params.distinguished_name = DistinguishedName::new();
    if let [name] = common_names {
      params.distinguished_name.push(DnType::CommonName, name);
    }
    let uris = uris.iter().map(|uri| SanType::URI(Ia5String::try_from(uri.as_str()).expect("ASCII")));
    params.subject_alt_names.extend(uris);
    let mut identity = self.authority.issue(params);
    if common_names.len() > 1 {
      identity.certificate = self.authority.reissue(&identity.certificate, common_names);
    }
    identity
  }

  /// The engines of a node with the certificate `own` and these settings.
  pub(crate) fn engines(&self, settings: &SslSettings, own: &Identity) -> RustlsEngineProvider {
    self.engines_with(settings, own, &crypto())
  }

  /// The engines of a client that shows no certificate, with these settings.
  pub(crate) fn anonymous_engines(&self, settings: &SslSettings) -> RustlsEngineProvider {
    let cryptography = CryptoProvider { key_provider: &UnfitKeys, ..(*crypto()).clone() };
    self.engines_with(settings, &self.client, &cryptography)
  }

  fn engines_with(
    &self,
    settings: &SslSettings,
    own: &Identity,
    cryptography: &CryptoProvider,
  ) -> RustlsEngineProvider {
    let trusted = Arc::clone(&self.roots);
    let credentials = SslCredentials { certificate_chain: own.chain(), private_key: own.private_key(), trusted };
    RustlsEngineProvider::from_settings(settings, &credentials, cryptography, &RecordingFlightRecorder::new())
      .expect("valid settings")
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
