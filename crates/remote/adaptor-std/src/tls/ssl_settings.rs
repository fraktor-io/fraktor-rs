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

use fraktor_remote_port::tls::TlsError;
use rustls::{
  crypto::CryptoProvider,
  version::{TLS12, TLS13},
  SupportedProtocolVersion,
};

use super::rustls_record_processor::{cipher_suite_name, protocol_name};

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
    [&TLS13, &TLS12]
      .into_iter()
      .find(|version| protocol_name(version.version) == self.protocol)
      .ok_or_else(|| TlsError::Failed(format!("protocol [{}] is not supported", self.protocol)))
  }

  /// Returns `available` with nothing but the enabled cipher suites (`setEnabledCipherSuites`) and with the
  /// random number generator of the settings (`SecureRandomFactory.scala:44-55`).
  pub(super) fn cryptography(&self, available: &CryptoProvider) -> Result<CryptoProvider, TlsError> {
    if !matches!(self.random_number_generator.as_str(), "" | "SecureRandom") {
      let name = &self.random_number_generator;
      return Err(TlsError::Failed(format!("random-number-generator [{name}] is not available")));
    }
    let suites = self.enabled_algorithms.iter().map(|name| {
      let found = available.cipher_suites.iter().find(|suite| cipher_suite_name(suite.suite()) == *name);
      found.copied().ok_or_else(|| TlsError::Failed(format!("cipher suite [{name}] is not supported")))
    });
    Ok(CryptoProvider { cipher_suites: suites.collect::<Result<_, _>>()?, ..available.clone() })
  }
}
