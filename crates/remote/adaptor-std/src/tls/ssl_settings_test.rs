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

use std::collections::HashSet;

use fraktor_remote_port::tls::TlsError;
use miniz_oxide::deflate::compress_to_vec_zlib;
use rustls::crypto::{ring, CryptoProvider};

use super::SslSettings;

fn cryptography() -> CryptoProvider {
  #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
  ring::default_provider()
}

fn generator(name: &str) -> SslSettings {
  SslSettings { random_number_generator: name.to_owned(), ..SslSettings::default() }
}

/// The values of `reference.conf:1224-1259`.
#[test]
fn the_defaults_are_those_of_pekko() {
  let settings = SslSettings::default();
  assert_eq!(settings.protocol, "TLSv1.3");
  assert_eq!(settings.enabled_algorithms, ["TLS_AES_128_GCM_SHA256", "TLS_AES_256_GCM_SHA384"]);
  assert_eq!(settings.random_number_generator, "");
  assert!(settings.require_mutual_authentication);
  assert!(!settings.hostname_verification);
}

#[test]
fn only_the_enabled_algorithms_are_left_in_their_order() {
  let algorithms = ["TLS_AES_256_GCM_SHA384", "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"];
  let settings =
    SslSettings { enabled_algorithms: algorithms.map(ToOwned::to_owned).to_vec(), ..SslSettings::default() };
  let cryptography = settings.cryptography(&cryptography()).expect("ring has both");
  let names: Vec<_> = cryptography.cipher_suites.iter().map(|suite| super::cipher_suite_name(suite.suite())).collect();
  assert_eq!(names, algorithms);
}

#[test]
fn an_unknown_name_is_refused() {
  let settings = SslSettings { enabled_algorithms: vec!["TLS_NULL".to_owned()], ..SslSettings::default() };
  let refusal = settings.cryptography(&cryptography()).err();
  assert_eq!(refusal, Some(TlsError::Failed("cipher suite [TLS_NULL] is not supported".to_owned())));

  let settings = SslSettings { protocol: "TLSv1.1".to_owned(), ..SslSettings::default() };
  let refusal = settings.protocol_version().err();
  assert_eq!(refusal, Some(TlsError::Failed("protocol [TLSv1.1] is not supported".to_owned())));

  // `SecureRandomFactoryInvalidPRNGSpec` (`SecureRandomFactorySpec.scala:29`).
  let refusal = generator("InvalidPRNG").cryptography(&cryptography()).err();
  let reason = "random-number-generator [InvalidPRNG] is not available";
  assert_eq!(refusal, Some(TlsError::Failed(reason.to_owned())));
}

/// "generate random" (`SecureRandomFactorySpec.scala:51-65`).
#[test]
fn generate_random() {
  for name in ["", "SecureRandom"] {
    let random = generator(name).cryptography(&cryptography()).expect("a known generator").secure_random;
    let mut bytes = [0_u8; 16];
    let drawn: HashSet<_> = (0..10)
      .map(|_| {
        random.fill(&mut bytes).expect("random bytes");
        bytes
      })
      .collect();
    assert_eq!(drawn.len(), 10, "[{name}]");
  }
}

/// "have random numbers that are not compressible, because then they are not random"
/// (`SecureRandomFactorySpec.scala:67-81`).
#[test]
fn have_random_numbers_that_are_not_compressible() {
  for name in ["", "SecureRandom"] {
    let random = generator(name).cryptography(&cryptography()).expect("a known generator").secure_random;
    let mut bytes = vec![0_u8; 1024 * 1024];
    assert!(compress_to_vec_zlib(&bytes, 6).len() < 5_000, "the check sees what is not random");
    random.fill(&mut bytes).expect("random bytes");
    assert!(compress_to_vec_zlib(&bytes, 6).len() > bytes.len(), "[{name}]");
  }
}
