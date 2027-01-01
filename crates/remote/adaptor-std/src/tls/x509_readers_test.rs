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

//! `X509ReadersSpec.scala`, and the shapes of names that its certificates do not have. What is expected of those is
//! what `X509Readers` of Pekko 2.0.0 answers on a JVM.

use std::collections::BTreeSet;

use fraktor_remote_port::tls::TlsError;
use rcgen::{CertificateParams, DistinguishedName, DnType, Ia5String, KeyPair, SanType};

use super::{super::tls_resources_test::load_cert, get_all_subject_names, upper_case, UNCHANGED_BY_JAVA};

const COMMON_NAME: &[u8] = &[0x55, 4, 3];
const COUNTRY: &[u8] = &[0x55, 4, 6];
const UNIT: &[u8] = &[0x55, 4, 11];
const SERIAL_NUMBER: &[u8] = &[0x55, 4, 5];
const USER_ID: &[u8] = &[9, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 1];
const ALTERNATIVE_NAMES: &[u8] = &[0x55, 0x1D, 0x11];

fn names<const N: usize>(names: [&str; N]) -> BTreeSet<String> {
  names.into_iter().map(ToOwned::to_owned).collect()
}

/// "read a certificate's name from the CN" (`X509ReadersSpec.scala:25-28`).
#[test]
fn read_a_certificates_name_from_the_cn() {
  let island = load_cert("/ssl/island.example.com.crt");
  assert_eq!(get_all_subject_names(&island), Ok(names(["island.example.com"])));
}

/// "read both the CN and the subject alternative names" (`X509ReadersSpec.scala:30-33`).
#[test]
fn read_both_the_cn_and_the_subject_alternative_names() {
  let server_cert = load_cert("/domain.crt");
  assert_eq!(get_all_subject_names(&server_cert), Ok(names(["pekko-remote", "localhost"])));
}

/// "read a certificate that has no SAN extension" (`X509ReadersSpec.scala:35-39`).
#[test]
fn read_a_certificate_that_has_no_san_extension() {
  let island = load_cert("/ssl/pem/selfsigned-certificate.pem");
  assert!(!island.windows(ALTERNATIVE_NAMES.len()).any(|bytes| bytes == ALTERNATIVE_NAMES), "it has no SAN");
  assert_eq!(get_all_subject_names(&island), Ok(names(["0d207b68-9a20-4ee8-92cb-bf9699581cf8"])));
}

/// `X509Readers.scala:43`.
#[test]
fn only_dns_names_count_among_the_alternative_names() {
  let text = |name: &str| Ia5String::try_from(name).expect("ASCII");
  let mut params = CertificateParams::default();
  params.distinguished_name = DistinguishedName::new();
  params.distinguished_name.push(DnType::OrganizationName, "organization.example.com");
  params.subject_alt_names = vec![
    SanType::Rfc822Name(text("mail@example.com")),
    SanType::URI(text("https://uri.example.com")),
    SanType::IpAddress([127, 0, 0, 1].into()),
    SanType::DnsName(text("*.example.com")),
    SanType::DnsName(text("*.example.com")),
  ];
  let certificate = params.self_signed(&KeyPair::generate().expect("key")).expect("certificate");
  assert_eq!(get_all_subject_names(certificate.der()), Ok(names(["*.example.com"])));
}

/// One element in DER.
fn der(tag: u8, content: &[u8]) -> Vec<u8> {
  let length = u8::try_from(content.len()).expect("a short element");
  let head = if length < 128 { vec![tag, length] } else { vec![tag, 0x81, length] };
  [&head, content].concat()
}

fn attribute(kind: &[u8], tag: u8, value: &[u8]) -> Vec<u8> {
  der(0x30, &[der(0x06, kind), der(tag, value)].concat())
}

/// The parts of a certificate that the reader looks at. Each element of `subject` is a relative distinguished name.
fn certificate(subject: &[Vec<Vec<u8>>], alternative_names: Option<&[u8]>) -> Vec<u8> {
  let subject = subject.iter().map(|attributes| der(0x31, &attributes.concat())).collect::<Vec<_>>().concat();
  let extension = |names| der(0x30, &[der(0x06, ALTERNATIVE_NAMES), der(0x01, &[0xFF]), der(0x04, names)].concat());
  let extensions = alternative_names.map(|names| der(0xA3, &der(0x30, &extension(names)))).unwrap_or_default();
  let sequence = || der(0x30, &[]);
  let body = [der(0x02, &[1]), sequence(), sequence(), sequence(), der(0x30, &subject), sequence(), extensions];
  der(0x30, &der(0x30, &body.concat()))
}

/// `collectFirst` takes the first relative distinguished name whose type is `CN`, and `Rdn.getType` tells the type
/// that sorts first (`X509Readers.scala:33-36`).
#[test]
fn the_first_common_name_counts_unless_a_type_that_sorts_before_it_shares_its_place() {
  let common_name = |name: &str| attribute(COMMON_NAME, 0x0C, name.as_bytes());
  let other = |kind| attribute(kind, 0x13, b"US");
  for (subject, expected) in [
    (vec![], names([])),
    (vec![vec![other(UNIT)]], names([])),
    (vec![vec![common_name("first")], vec![common_name("second")]], names(["first"])),
    (vec![vec![common_name("aaa"), common_name("bbb")]], names(["aaa"])),
    (vec![vec![common_name("name"), other(UNIT)]], names(["name"])),
    (vec![vec![other(USER_ID), common_name("name")]], names(["name"])),
    (vec![vec![common_name("name"), other(COUNTRY)]], names([])),
    (vec![vec![common_name("name"), other(SERIAL_NUMBER)]], names([])),
    (vec![vec![common_name("skipped"), other(COUNTRY)], vec![common_name("next")]], names(["next"])),
  ] {
    assert_eq!(get_all_subject_names(&certificate(&subject, None)), Ok(expected), "{subject:?}");
  }
}

/// `getValue` tells the value that `getType` belongs to, and the public documentation of `Rdn` leaves open which of
/// several values that is (`X509Readers.scala:33-36`). On Temurin 26.0.2 and 27 it is the one that sorts first in upper
/// case by its UTF-16 code units, and the first one in the certificate among equal ones. A value without text sorts as
/// `#` and its encoding in lower-case hexadecimal digits.
#[test]
fn among_the_common_names_of_one_place_the_value_that_sorts_first_counts() {
  let text = |name: &'static str| (0x0C, name.as_bytes());
  for (values, expected) in [
    (vec![text("bbb"), text("aaa")], Some("aaa")),
    (vec![text("c"), text("b"), text("a"), text("b")], Some("a")),
    (vec![text("ab"), text("a")], Some("a")),
    (vec![text("a"), text("")], Some("")),
    (vec![text("same"), text("same")], Some("same")),
    // The case does not count, and equal values keep their order.
    (vec![text("b"), text("A")], Some("A")),
    (vec![text("B"), text("a")], Some("a")),
    (vec![text("Name"), text("name")], Some("Name")),
    (vec![text("name"), text("Name")], Some("name")),
    (vec![text("_"), text("a")], Some("a")),
    (vec![text("st"), text("\u{DF}")], Some("\u{DF}")),
    (vec![text("\u{DF}"), text("sr")], Some("sr")),
    (vec![text("ss"), text("\u{DF}")], Some("ss")),
    // Every space counts.
    (vec![text("a "), text("a")], Some("a")),
    (vec![text("a b"), text("a  b")], Some("a  b")),
    // A surrogate pair sorts before the last characters of the basic plane, unlike in UTF-8.
    (vec![text("\u{FFFF}"), text("\u{10000}")], Some("\u{10000}")),
    // The types of the values do not count.
    (vec![(0x13, b"b"), (0x1E, b"\0a")], Some("a")),
    (vec![(0x1E, b"\0b"), (0x14, b"\xE9"), (0x16, b"a")], Some("a")),
    // A value without text hides the text after it only.
    (vec![text("a"), (0x04, b"b")], None),
    (vec![(0x04, b"a"), text("\"")], Some("\"")),
    (vec![(0x04, b"\xAB"), text("#0401AC")], Some("#0401AC")),
    (vec![text("#040111"), (0x04, b"\x11")], Some("#040111")),
    (vec![(0x04, b"\x11"), text("#040111")], None),
    (vec![(0x1C, b"\0\0\0!"), text("\"")], Some("\"")),
    // A lone surrogate takes the character after it along, and a last odd byte counts.
    (vec![(0x1E, b"\xD8\0\0x"), text("\u{FFFD}A")], Some("\u{FFFD}")),
    (vec![(0x1E, b"\0ce"), text("C")], Some("C")),
  ] {
    let common_names: Vec<_> = values.iter().map(|&(tag, value)| attribute(COMMON_NAME, tag, value)).collect();
    let with = |kind| [common_names.as_slice(), &[attribute(kind, 0x13, b"US")]].concat();
    let next = || vec![attribute(COMMON_NAME, 0x0C, b"")];
    let expected: BTreeSet<_> = expected.map(ToOwned::to_owned).into_iter().collect();
    for subject in [vec![common_names.clone(), next()], vec![with(UNIT), next()]] {
      assert_eq!(get_all_subject_names(&certificate(&subject, None)), Ok(expected.clone()), "{values:?}");
    }
    assert_eq!(get_all_subject_names(&certificate(&[with(COUNTRY)], None)), Ok(names([])), "{values:?} and a country");
  }
}

/// The table of `String.toUpperCase(Locale.ROOT)` on Temurin 26.0.2 and 27: how many characters it changes, and the
/// FNV-1a hash of the UTF-16 code units of each of them and its upper case. It fails when a new version of Rust changes
/// more characters than Java.
#[test]
fn the_upper_case_is_the_one_of_java_for_every_character() {
  let (mut changed, mut hash) = (0, 0xCBF2_9CE4_8422_2325_u64);
  for character in char::MIN..=char::MAX {
    let text = character.to_string();
    let upper = upper_case(&text);
    if upper != text {
      changed += 1;
      for unit in text.encode_utf16().chain(upper.encode_utf16()) {
        hash = (hash ^ u64::from(unit)).wrapping_mul(0x0100_0000_01B3);
      }
    }
  }
  assert_eq!((changed, hash), (1580, 0xC040_6AD6_4389_FFD3));
}

/// On Temurin 26.0.2 and 27 none of these characters is equal to what Rust has as its upper case.
#[test]
fn a_character_without_upper_case_in_java_sorts_as_itself() {
  for character in UNCHANGED_BY_JAVA {
    let (own, mapped) = (character.to_string(), character.to_uppercase().to_string());
    assert_ne!(own, mapped, "Rust has an upper case");
    let expected = if character < '\u{10000}' { &own } else { &mapped };
    for order in [[&own, &mapped], [&mapped, &own]] {
      let subject = [order.map(|name| attribute(COMMON_NAME, 0x0C, name.as_bytes())).into()];
      let found = get_all_subject_names(&certificate(&subject, None));
      assert_eq!(found, Ok(names([expected.as_str()])), "{:x}", u32::from(character));
    }
  }
}

#[test]
fn a_common_name_of_any_text_type_is_read() {
  for (tag, value, expected) in [
    (0x0C, " two  words \u{65E5}".as_bytes(), Some(" two  words \u{65E5}")),
    (0x0C, b"\xFF", Some("\u{FFFD}")),
    (0x13, b"Example.COM", Some("Example.COM")),
    (0x14, b"cn-\xE9", Some("cn-\u{E9}")),
    (0x16, b"cn-\xE9", Some("cn-\u{E9}")),
    (0x1B, b"cn", Some("cn")),
    (0x1C, b"", Some("")),
    (0x1C, b"\0\0\xD7\xFF\0\0\xE0\0\0\x01\xD8\0\0\x10\xFF\xFF", Some("\u{D7FF}\u{E000}\u{1D800}\u{10FFFF}")),
    (0x1C, b"\0\0\0c\0\0\x65\xE5\0\x01\xF3\x0D", Some("c\u{65E5}\u{1F30D}")),
    (0x1E, b"\x00c\x65\xE5", Some("c\u{65E5}")),
    (0x1E, b"\xD8\0x", Some("\u{FFFD}")),
    (0x1E, b"\xD8\0\0x", Some("\u{FFFD}")),
    (0x1E, b"\0x\xD8\0\0y\0z", Some("x\u{FFFD}z")),
    (0x1E, b"\xD8\0\xD8\0\0x", Some("\u{FFFD}x")),
    (0x1E, b"\xD8\0\xD8\0\xDC\0", Some("\u{FFFD}\u{FFFD}")),
    (0x1E, b"\xDC\0\0x", Some("\u{FFFD}x")),
    (0x1E, b"\0ce", Some("c\u{FFFD}")),
    (0x1E, b"c", Some("\u{FFFD}")),
    // A NumericString, a VisibleString, and an OCTET STRING.
    (0x12, b"cn", None),
    (0x1A, b"cn", None),
    (0x04, b"cn", None),
  ] {
    let expected = expected.map(ToOwned::to_owned).into_iter().collect::<BTreeSet<_>>();
    // A name that is no text still hides the second one.
    let subject = [vec![attribute(COMMON_NAME, tag, value)], vec![attribute(COMMON_NAME, 0x0C, b"second")]];
    assert_eq!(get_all_subject_names(&certificate(&subject, None)), Ok(expected), "{tag:#04x}");
  }
}

#[test]
fn a_malformed_universal_string_yields_neither_a_prefix_nor_a_later_common_name() {
  for invalid in [b"\0".as_slice(), b"\0\0", b"\0\0\0", b"\0\0\xD8\0", b"\0\x11\0\0"] {
    let value = [b"\0\0\0a".as_slice(), invalid].concat();
    let subject = [vec![attribute(COMMON_NAME, 0x1C, &value)], vec![attribute(COMMON_NAME, 0x0C, b"second")]];
    assert_eq!(get_all_subject_names(&certificate(&subject, None)), Ok(names([])), "{value:?}");
  }
}

/// `CertificateFactory` refuses such certificates.
#[test]
fn a_certificate_that_cannot_be_read_is_refused() {
  let island = load_cert("/ssl/island.example.com.crt");
  let broken = |length: usize| get_all_subject_names(&island[..length]);
  for length in [0, 1, 4, island.len() - 1] {
    assert!(matches!(broken(length), Err(TlsError::Failed(_))), "{length} bytes");
  }
  let subject = [vec![attribute(COMMON_NAME, 0x0C, b"name")]];
  assert_eq!(
    get_all_subject_names(&certificate(&subject, Some(&der(0x30, &der(0x82, b"dns"))))),
    Ok(names(["name", "dns"]))
  );
  for alternatives in [der(0x30, &[]), der(0x30, &[0x82, 4]), der(0x31, &der(0x82, b"dns")), Vec::new()] {
    let outcome = get_all_subject_names(&certificate(&subject, Some(&alternatives)));
    assert!(matches!(outcome, Err(TlsError::Failed(_))), "{alternatives:?}: {outcome:?}");
  }
}
