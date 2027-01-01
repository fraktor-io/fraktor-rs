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

//! The certificates of the specs, made for the run with the names of those in `remote/src/test/resources`
//! (`TlsResourcesSpec.scala:91-99`).

use std::sync::Arc;

use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, DnValue, IsCa, KeyPair};
use rustls::{
  pki_types::{CertificateDer, PrivateKeyDer},
  RootCertStore,
};

use super::SslCredentials;

/// An authority that signs the certificates of nodes that trust it.
pub(super) struct Authority {
  certificate: Certificate,
  key: KeyPair,
}

impl Authority {
  pub(super) fn new() -> Self {
    let key = KeyPair::generate().expect("key");
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    Self { certificate: params.self_signed(&key).expect("authority"), key }
  }

  /// A node whose certificate has `name` as its common name and as its only DNS name.
  pub(super) fn issue(&self, name: &str) -> SslCredentials {
    let key = KeyPair::generate().expect("key");
    let mut params = CertificateParams::new(vec![name.to_owned()]).expect("a valid name");
    params.distinguished_name.push(DnType::CommonName, name);
    let certificate = params.signed_by(&key, &self.certificate, &self.key).expect("certificate");
    let mut trusted = RootCertStore::empty();
    trusted.add(self.certificate.der().clone()).expect("root");
    SslCredentials {
      certificate_chain: vec![certificate.der().clone()],
      private_key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
      trusted: Arc::new(trusted),
    }
  }
}

/// A self-signed certificate with this common name and these DNS names.
pub(super) fn certificate(common_name: impl Into<DnValue>, dns_names: &[&str]) -> CertificateDer<'static> {
  let names = dns_names.iter().copied().map(ToOwned::to_owned).collect::<Vec<_>>();
  let mut params = CertificateParams::new(names).expect("valid names");
  params.distinguished_name.push(DnType::OrganizationName, "Example Company");
  params.distinguished_name.push(DnType::OrganizationalUnitName, "Example Org");
  params.distinguished_name.push(DnType::CommonName, common_name);
  params.self_signed(&KeyPair::generate().expect("key")).expect("certificate").der().clone()
}

pub(super) fn load_cert(resource: &str) -> CertificateDer<'static> {
  match resource {
    | "/domain.crt" => certificate("pekko-remote", &["localhost"]),
    | "/ssl/one.example.com.crt" => certificate("one.example.com", &["one.example.com", "example.com"]),
    | "/ssl/two.example.com.crt" => certificate("two.example.com", &["two.example.com", "example.com"]),
    | "/ssl/island.example.com.crt" => certificate("island.example.com", &["island.example.com"]),
    | "/ssl/pem/selfsigned-certificate.pem" => certificate("0d207b68-9a20-4ee8-92cb-bf9699581cf8", &[]),
    | other => panic!("no certificate `{other}`"),
  }
}
