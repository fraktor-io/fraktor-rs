// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Whether the held bytes contain a complete TLS record (`hasCompleteTlsRecord`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsEngineHelpers.scala:69-84`,
//! `io_tls_impl.qnt` `hasCompleteTlsRecord`).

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
