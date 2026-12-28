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

//! The check of a server certificate with `hostname-verification = off`.

use std::sync::Arc;

use rustls::{
  client::{
    danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    verify_server_cert_signed_by_trust_anchor,
  },
  crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms},
  pki_types::{CertificateDer, ServerName, UnixTime},
  server::ParsedCertificate,
  DigitallySignedStruct, Error, RootCertStore, SignatureScheme,
};

/// Accepts a valid certificate of a trusted authority, whatever name it is for.
///
/// Pekko without the endpoint identification of `ConfigSSLEngineProvider.scala:157-161` does the same: the trust
/// managers still judge the certificate.
#[derive(Debug)]
pub(super) struct AnyNameVerifier {
  trusted: Arc<RootCertStore>,
  algorithms: WebPkiSupportedAlgorithms,
}

impl AnyNameVerifier {
  pub(super) const fn new(trusted: Arc<RootCertStore>, algorithms: WebPkiSupportedAlgorithms) -> Self {
    Self { trusted, algorithms }
  }
}

impl ServerCertVerifier for AnyNameVerifier {
  fn verify_server_cert(
    &self,
    end_entity: &CertificateDer<'_>,
    intermediates: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    now: UnixTime,
  ) -> Result<ServerCertVerified, Error> {
    let certificate = ParsedCertificate::try_from(end_entity)?;
    verify_server_cert_signed_by_trust_anchor(&certificate, &self.trusted, intermediates, now, self.algorithms.all)?;
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    certificate: &CertificateDer<'_>,
    signed: &DigitallySignedStruct,
  ) -> Result<HandshakeSignatureValid, Error> {
    verify_tls12_signature(message, certificate, signed, &self.algorithms)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    certificate: &CertificateDer<'_>,
    signed: &DigitallySignedStruct,
  ) -> Result<HandshakeSignatureValid, Error> {
    verify_tls13_signature(message, certificate, signed, &self.algorithms)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.algorithms.supported_schemes()
  }
}
