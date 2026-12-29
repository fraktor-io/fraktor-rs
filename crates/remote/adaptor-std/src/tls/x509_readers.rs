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

use fraktor_remote_domain::tls::{AttributePlace, CommonNameChoice, ExactBytes};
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
fn common_name(subject: &[u8]) -> Result<Option<String>, TlsError> {
  let mut subject = DerReader::new(subject);
  while !subject.is_empty() {
    let mut attributes = DerReader::new(subject.take(SET)?);
    let (mut places, mut values) = (Vec::new(), Vec::new());
    while !attributes.is_empty() {
      let mut attribute = DerReader::new(attributes.take(SEQUENCE)?);
      places.push(AttributePlace::of(ExactBytes::new(attribute.take(OBJECT_IDENTIFIER)?)));
      values.push(attribute.next()?);
    }
    if let CommonNameChoice::At(index) = CommonNameChoice::of(&places) {
      let (tag, value) = values[index];
      return Ok(text(tag, value));
    }
  }
  Ok(None)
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

/// The text of an attribute, or `None` for an unsupported type or a malformed `UniversalString`.
fn text(tag: u8, value: &[u8]) -> Option<String> {
  match tag {
    // UTF8String.
    | 0x0C => Some(String::from_utf8_lossy(value).into_owned()),
    // PrintableString, TeletexString, IA5String, and GeneralString.
    | 0x13 | 0x14 | 0x16 | 0x1B => Some(latin1(value)),
    // UniversalString.
    | 0x1C => {
      let (units, []) = value.as_chunks() else { return None };
      units.iter().copied().map(u32::from_be_bytes).map(char::from_u32).collect()
    },
    // BMPString.
    | 0x1E => {
      let units = value.as_chunks().0.iter().copied().map(u16::from_be_bytes);
      Some(char::decode_utf16(units).map(|unit| unit.unwrap_or(char::REPLACEMENT_CHARACTER)).collect())
    },
    | _ => None,
  }
}

fn latin1(value: &[u8]) -> String {
  value.iter().copied().map(char::from).collect()
}
