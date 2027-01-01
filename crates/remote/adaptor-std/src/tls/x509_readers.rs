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
    | Some(encoding) => decode(encoding, value).to_uppercase(),
  };
  text.encode_utf16().collect()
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
    | CommonNameEncoding::Utf16Be => {
      let units = value.as_chunks().0.iter().copied().map(u16::from_be_bytes);
      char::decode_utf16(units).map(|unit| unit.unwrap_or(char::REPLACEMENT_CHARACTER)).collect()
    },
  }
}

fn latin1(value: &[u8]) -> String {
  value.iter().copied().map(char::from).collect()
}
