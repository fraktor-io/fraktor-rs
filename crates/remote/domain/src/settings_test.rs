// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::{CipherSuiteChoice, RandomSource, SettingBound, SettingName, TlsProtocol};

#[test]
fn a_bound_admits_the_values_up_to_its_edge() {
  let cases: [(SettingBound, &[u128], &[u128]); 4] = [
    (SettingBound::MoreThan(0), &[1, u128::MAX], &[0]),
    (SettingBound::AtLeast(32), &[32, 33], &[0, 31]),
    (SettingBound::LessThan(20), &[0, 19], &[20, 21]),
    (SettingBound::Within(1, 10), &[1, 10], &[0, 11]),
  ];
  for (bound, admitted, refused) in cases {
    assert!(admitted.iter().all(|value| bound.admits(*value)), "{bound:?}");
    assert!(!refused.iter().any(|value| bound.admits(*value)), "{bound:?}");
  }
}

#[test]
fn a_name_is_only_itself() {
  for name in ["", "T", "TLSv1.3"] {
    assert!(SettingName::new(name.as_bytes()).is(name.as_bytes()), "[{name}]");
  }
  for other in ["", "TLSv1.", "TLSv1.33", "TLSv1.2", "tlsv1.3", " TLSv1.3"] {
    assert!(!SettingName::new(b"TLSv1.3").is(other.as_bytes()), "[{other}]");
    assert!(!SettingName::new(other.as_bytes()).is(b"TLSv1.3"), "[{other}]");
  }
}

#[test]
fn only_two_protocols_are_known() {
  assert_eq!(TlsProtocol::of(SettingName::new(b"TLSv1.3")), Some(TlsProtocol::Tls13));
  assert_eq!(TlsProtocol::of(SettingName::new(b"TLSv1.2")), Some(TlsProtocol::Tls12));
  for name in ["", "TLS", "TLSv1", "TLSv1.1", "TLSv1.30", "tlsv1.3", "SSLv3"] {
    assert_eq!(TlsProtocol::of(SettingName::new(name.as_bytes())), None, "[{name}]");
  }
}

/// `SecureRandomFactory.scala:45-52`.
#[test]
fn an_empty_name_and_secure_random_are_the_default_generator() {
  for name in ["", "SecureRandom"] {
    assert_eq!(RandomSource::of(SettingName::new(name.as_bytes())), RandomSource::PlatformDefault, "[{name}]");
  }
  for name in [" ", "securerandom", "SecureRandom ", "SHA1PRNG", "NativePRNG", "InvalidPRNG"] {
    assert_eq!(RandomSource::of(SettingName::new(name.as_bytes())), RandomSource::Named, "[{name}]");
  }
}

#[test]
fn the_first_cipher_suite_with_the_name_is_chosen() {
  for (has_name, choice) in [
    ([].as_slice(), CipherSuiteChoice::Missing),
    (&[false, false], CipherSuiteChoice::Missing),
    (&[true, false], CipherSuiteChoice::Available(0)),
    (&[false, true, true], CipherSuiteChoice::Available(1)),
    (&[false, false, true], CipherSuiteChoice::Available(2)),
  ] {
    assert_eq!(CipherSuiteChoice::of(has_name), choice, "{has_name:?}");
  }
}
