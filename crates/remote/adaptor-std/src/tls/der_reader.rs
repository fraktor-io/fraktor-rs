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

//! The elements of a certificate, one after the other.

use fraktor_remote_domain::tls::DerElement;
use fraktor_remote_port::tls::TlsError;

/// Takes the elements in DER off the front of some bytes.
#[derive(Clone, Copy)]
pub(super) struct DerReader<'a> {
  rest: &'a [u8],
}

impl<'a> DerReader<'a> {
  pub(super) const fn new(bytes: &'a [u8]) -> Self {
    Self { rest: bytes }
  }

  pub(super) const fn is_empty(self) -> bool {
    self.rest.is_empty()
  }

  /// The tag and the content of the next element.
  pub(super) fn next(&mut self) -> Result<(u8, &'a [u8]), TlsError> {
    let element =
      DerElement::read(self.rest).ok_or_else(|| TlsError::Failed("the certificate is not valid DER".to_owned()))?;
    let content = &self.rest[element.start..element.end];
    self.rest = &self.rest[element.end..];
    Ok((element.tag, content))
  }

  /// The next element as it is encoded, with its tag and its length.
  pub(super) fn next_encoded(&mut self) -> Result<&'a [u8], TlsError> {
    let bytes = self.rest;
    self.next()?;
    Ok(&bytes[..bytes.len() - self.rest.len()])
  }

  /// The content of the next element, which must have this tag.
  pub(super) fn take(&mut self, tag: u8) -> Result<&'a [u8], TlsError> {
    match self.next()? {
      | (found, content) if found == tag => Ok(content),
      | (found, _) => {
        Err(TlsError::Failed(format!("the certificate has an element with tag {found:#04x} instead of {tag:#04x}")))
      },
    }
  }

  /// The content of the next element if it has this tag.
  pub(super) fn take_optional(&mut self, tag: u8) -> Result<Option<&'a [u8]>, TlsError> {
    if self.rest.first() == Some(&tag) {
      self.take(tag).map(Some)
    } else {
      Ok(None)
    }
  }
}
