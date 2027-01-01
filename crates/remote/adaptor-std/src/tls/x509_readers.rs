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

//! The subject names of a certificate (`X509Readers.scala:29-55`).

#[cfg(test)]
#[path = "x509_readers_test.rs"]
mod tests;

use std::collections::BTreeSet;

use fraktor_remote_domain::tls::{AttributePlace, CommonNameChoice, CommonNameEncoding, ExactBytes};
use fraktor_remote_port::tls::TlsError;

use super::der_reader::DerReader;

const BOOLEAN: u8 = 0x01;
const INTEGER: u8 = 0x02;
const OCTET_STRING: u8 = 0x04;
const OBJECT_IDENTIFIER: u8 = 0x06;
const SEQUENCE: u8 = 0x30;
const SET: u8 = 0x31;
/// `version` and `extensions` of a `TBSCertificate` (RFC 5280, 4.1).
const VERSION: u8 = 0xA0;
const EXTENSIONS: u8 = 0xA3;
/// `id-ce-subjectAltName` (RFC 5280, 4.2.1.6).
const SUBJECT_ALTERNATIVE_NAME: ExactBytes<'_> = ExactBytes::new(&[0x55, 0x1D, 0x11]);
/// `dNSName` of a `GeneralName`, the one kind of alternative name that counts.
const DNS_NAME: u8 = 0x82;
/// The characters that have an upper case in Rust 1.100.1 and none on Temurin 26.0.2 and 27.
const UNCHANGED_BY_JAVA: [char; 21] = [
  '\u{277}',
  '\u{27C}',
  '\u{AB4B}',
  '\u{AB4C}',
  '\u{1DF41}',
  '\u{1DF49}',
  '\u{1DF4B}',
  '\u{1DF4E}',
  '\u{1DF52}',
  '\u{1DF69}',
  '\u{1DF6B}',
  '\u{1DF6D}',
  '\u{1DF6F}',
  '\u{1DF73}',
  '\u{1DF75}',
  '\u{1DF77}',
  '\u{1DF79}',
  '\u{1DF7B}',
  '\u{1DF7D}',
  '\u{1DF7F}',
  '\u{1DF95}',
];

/// Reads the common name and the DNS names among the subject alternative names of a certificate in DER form.
///
/// # Errors
///
/// Returns [`TlsError::Failed`] when the certificate or its subject alternative names cannot be read.
pub(super) fn get_all_subject_names(certificate: &[u8]) -> Result<BTreeSet<String>, TlsError> {
  let mut body = DerReader::new(DerReader::new(DerReader::new(certificate).take(SEQUENCE)?).take(SEQUENCE)?);
  body.take_optional(VERSION)?;
  body.take(INTEGER)?;
  // The algorithm of the signature, the issuer, and the validity.
  for _ in 0..3 {
    body.take(SEQUENCE)?;
  }
  let mut names: BTreeSet<_> = common_name(body.take(SEQUENCE)?)?.into_iter().collect();
  while !body.is_empty() {
    if let (EXTENSIONS, extensions) = body.next()? {
      add_alternative_names(DerReader::new(extensions).take(SEQUENCE)?, &mut names)?;
    }
  }
  Ok(names)
}

/// The first relative distinguished name that is a common name. A value that is no text hides those after it.
///
/// Several common names in one relative distinguished name sort by [`sort_key`].
fn common_name(subject: &[u8]) -> Result<Option<String>, TlsError> {
  let mut subject = DerReader::new(subject);
  while !subject.is_empty() {
    let mut attributes = DerReader::new(subject.take(SET)?);
    let (mut keys, mut values) = (Vec::new(), Vec::new());
    while !attributes.is_empty() {
      let mut attribute = DerReader::new(attributes.take(SEQUENCE)?);
      let place = AttributePlace::of(ExactBytes::new(attribute.take(OBJECT_IDENTIFIER)?));
      let encoded = attribute.next_encoded()?;
      let (tag, value) = DerReader::new(encoded).next()?;
      keys.push((place, sort_key(tag, value, encoded)));
      values.push((tag, value));
    }
    if let CommonNameChoice::At(index) = CommonNameChoice::of(&keys) {
      let (tag, value) = values[index];
      return Ok(CommonNameEncoding::of(tag, value).map(|encoding| decode(encoding, value)));
    }
  }
  Ok(None)
}

/// The UTF-16 code units by which `Rdn` sorts a value, as Temurin 26.0.2 and 27 show it: those of the text in upper
/// case, or of `#` and the encoding in hexadecimal digits for a value that `X500Principal.getName` does not write as
/// text. A `UniversalString` is one of the latter.
fn sort_key(tag: u8, value: &[u8], encoded: &[u8]) -> Vec<u16> {
  let text = match CommonNameEncoding::of(tag, value) {
    | None | Some(CommonNameEncoding::Utf32Be) => {
      let digits: Vec<_> = encoded.iter().map(|byte| format!("{byte:02x}")).collect();
      format!("#{}", digits.concat())
    },
    | Some(encoding) => upper_case(&decode(encoding, value)),
  };
  text.encode_utf16().collect()
}

/// `String.toUpperCase(Locale.ROOT)` of Java 26 and 27.
fn upper_case(text: &str) -> String {
  let mut upper = String::with_capacity(text.len());
  for character in text.chars() {
    if UNCHANGED_BY_JAVA.contains(&character) {
      upper.push(character);
    } else {
      upper.extend(character.to_uppercase());
    }
  }
  upper
}

fn add_alternative_names(extensions: &[u8], names: &mut BTreeSet<String>) -> Result<(), TlsError> {
  let mut extensions = DerReader::new(extensions);
  while !extensions.is_empty() {
    let mut extension = DerReader::new(extensions.take(SEQUENCE)?);
    let identifier = extension.take(OBJECT_IDENTIFIER)?;
    extension.take_optional(BOOLEAN)?;
    if !SUBJECT_ALTERNATIVE_NAME.is(identifier) {
      continue;
    }
    let mut alternatives = DerReader::new(DerReader::new(extension.take(OCTET_STRING)?).take(SEQUENCE)?);
    if alternatives.is_empty() {
      return Err(TlsError::Failed("the certificate has no name in its subject alternative names".to_owned()));
    }
    while !alternatives.is_empty() {
      if let (DNS_NAME, name) = alternatives.next()? {
        names.insert(latin1(name));
      }
    }
  }
  Ok(())
}

fn decode(encoding: CommonNameEncoding, value: &[u8]) -> String {
  match encoding {
    | CommonNameEncoding::Utf8 => String::from_utf8_lossy(value).into_owned(),
    | CommonNameEncoding::Latin1 => latin1(value),
    | CommonNameEncoding::Utf32Be => value
      .as_chunks()
      .0
      .iter()
      .copied()
      .map(u32::from_be_bytes)
      .map(|point| char::from_u32(point).expect("CommonNameEncoding checked every scalar"))
      .collect(),
    | CommonNameEncoding::Utf16Be => utf16(value),
  }
}

/// A high surrogate takes the next code unit along, also when that is no low surrogate and both become one replacement
/// character. A last odd byte is replaced as well, alone or with the high surrogate in front of it.
fn utf16(mut value: &[u8]) -> String {
  let mut text = String::new();
  while !value.is_empty() {
    let is_high_surrogate = matches!(value, [0xD8..=0xDB, _, ..]);
    let length = if is_high_surrogate { 4 } else { 2 };
    let (character, rest) = value.split_at(length.min(value.len()));
    let units = character.as_chunks().0.iter().copied().map(u16::from_be_bytes);
    text.push(char::decode_utf16(units).next().and_then(Result::ok).unwrap_or(char::REPLACEMENT_CHARACTER));
    value = rest;
  }
  text
}

fn latin1(value: &[u8]) -> String {
  value.iter().copied().map(char::from).collect()
}
