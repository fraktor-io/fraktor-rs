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

//! Whether the held bytes contain a complete TLS record (`hasCompleteTlsRecord`,
//! `TlsEngineHelpers.scala:69-84`, `io_tls_impl.qnt` `hasCompleteTlsRecord`).

const HEADER_SIZE: usize = 5;
const MAJOR_VERSION: u8 = 3;
const MIN_CONTENT_TYPE: u8 = 20;
const MAX_CONTENT_TYPE: u8 = 23;
/// The longest protected fragment of any TLS version (2^14 + 2048, RFC 5246, section 6.2.3).
const MAX_FRAGMENT_LENGTH: usize = 18_432;

/// The five bytes at the start of a TLS record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordHeader {
  /// Kind of the record.
  pub content_type: u8,
  /// First byte of the protocol version.
  pub major_version: u8,
  /// Number of bytes behind the header.
  pub fragment_length: usize,
}

impl RecordHeader {
  /// Returns `true` when `held` bytes, counted from the start of this header, let the engine go on.
  ///
  /// The engine also gets a header that it has to refuse: more bytes would not help it.
  #[must_use]
  pub const fn is_complete_in(self, held: usize) -> bool {
    if self.major_version != MAJOR_VERSION
      || self.content_type < MIN_CONTENT_TYPE
      || self.content_type > MAX_CONTENT_TYPE
      || self.fragment_length > MAX_FRAGMENT_LENGTH
    {
      return true;
    }
    held >= HEADER_SIZE + self.fragment_length
  }

  /// Returns `true` when `held` starts with a complete record; less than a header is none.
  #[must_use]
  pub const fn is_complete_at_start_of(held: &[u8]) -> bool {
    if held.len() < HEADER_SIZE {
      return false;
    }
    let fragment_length = (held[3] as usize) * 256 + held[4] as usize;
    Self { content_type: held[0], major_version: held[1], fragment_length }.is_complete_in(held.len())
  }
}
