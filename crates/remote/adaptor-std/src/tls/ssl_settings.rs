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

//! What `pekko.remote.artery.ssl.config-ssl-engine` sets besides the stores (`reference.conf:1200-1260`).

#[cfg(test)]
#[path = "ssl_settings_test.rs"]
mod tests;

use fraktor_remote_domain::settings::{CipherSuiteChoice, RandomSource, SettingName, TlsProtocol};
use fraktor_remote_port::tls::TlsError;
use rustls::{
  crypto::CryptoProvider,
  version::{TLS12, TLS13},
  SupportedCipherSuite, SupportedProtocolVersion,
};

use super::rustls_record_processor::cipher_suite_name;

/// The settings of the TLS engines, which start as those of Pekko (`reference.conf:1223-1259`).
///
/// The names are those of the configuration. They are checked when a
/// [`RustlsEngineProvider`](super::RustlsEngineProvider) is made of them, because the cryptography that it is given
/// decides which cipher suites there are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SslSettings {
  /// The only protocol of the engines, `TLSv1.3` or `TLSv1.2` (`protocol`).
  pub protocol: String,
  /// The only cipher suites of the engines, the preferred one first (`enabled-algorithms`).
  pub enabled_algorithms: Vec<String>,
  /// Where the random numbers come from (`random-number-generator`). An empty name and `SecureRandom` stand for the
  /// secure generator of the cryptography provider. No other generator is known.
  pub random_number_generator: String,
  /// Whether a server asks every client for a trusted certificate (`require-mutual-authentication`).
  pub require_mutual_authentication: bool,
  /// Whether a client wants the certificate of the server to be for the hostname that it connects to
  /// (`hostname-verification`). The certificate has to be a trusted one in any case.
  pub hostname_verification: bool,
}

impl Default for SslSettings {
  fn default() -> Self {
    Self {
      protocol: "TLSv1.3".to_owned(),
      enabled_algorithms: vec!["TLS_AES_128_GCM_SHA256".to_owned(), "TLS_AES_256_GCM_SHA384".to_owned()],
      random_number_generator: String::new(),
      require_mutual_authentication: true,
      hostname_verification: false,
    }
  }
}

impl SslSettings {
  pub(super) fn protocol_version(&self) -> Result<&'static SupportedProtocolVersion, TlsError> {
    match TlsProtocol::of(SettingName::new(self.protocol.as_bytes())) {
      | Some(TlsProtocol::Tls13) => Ok(&TLS13),
      | Some(TlsProtocol::Tls12) => Ok(&TLS12),
      | None => Err(TlsError::Failed(format!("protocol [{}] is not supported", self.protocol))),
    }
  }

  /// Returns `available` with nothing but the enabled cipher suites (`setEnabledCipherSuites`) and with the
  /// random number generator of the settings (`SecureRandomFactory.scala:44-55`).
  pub(super) fn cryptography(&self, available: &CryptoProvider) -> Result<CryptoProvider, TlsError> {
    match RandomSource::of(SettingName::new(self.random_number_generator.as_bytes())) {
      | RandomSource::PlatformDefault => {},
      | RandomSource::Named => {
        let name = &self.random_number_generator;
        return Err(TlsError::Failed(format!("random-number-generator [{name}] is not available")));
      },
    }
    let suites = self.enabled_algorithms.iter().map(|name| cipher_suite(name, available));
    Ok(CryptoProvider { cipher_suites: suites.collect::<Result<_, _>>()?, ..available.clone() })
  }
}

fn cipher_suite(name: &str, available: &CryptoProvider) -> Result<SupportedCipherSuite, TlsError> {
  let enabled = SettingName::new(name.as_bytes());
  let suites = &available.cipher_suites;
  let has_name: Vec<_> = suites.iter().map(|suite| enabled.is(cipher_suite_name(suite.suite()).as_bytes())).collect();
  match CipherSuiteChoice::of(&has_name) {
    | CipherSuiteChoice::Available(place) => Ok(suites[place]),
    | CipherSuiteChoice::Missing => Err(TlsError::Failed(format!("cipher suite [{name}] is not supported"))),
  }
}
