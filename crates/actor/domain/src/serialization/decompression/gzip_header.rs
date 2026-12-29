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

//! The header of a gzip member (RFC 1952 section 2.3).

use super::Crc32;

#[cfg(test)]
#[path = "gzip_header_test.rs"]
mod tests;

const ID1: u8 = 0x1F;
const ID2: u8 = 0x8B;
const DEFLATE: u8 = 8;
const FHCRC: u8 = 2;
const FEXTRA: u8 = 4;
const FNAME: u8 = 8;
const FCOMMENT: u8 = 16;
/// The bytes that every header has: ID1, ID2, CM, FLG, MTIME, XFL, and OS.
const FIXED_LENGTH: usize = 10;
/// The fixed bytes of a header and a trailer. Deflate data takes at least one more byte.
const FRAME_LENGTH: usize = 18;

/// What the bytes at the start of a gzip member are.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GzipHeader {
  /// A header of this many bytes. Deflate data follows.
  Complete(usize),
  /// The bytes end inside the header.
  Truncated,
  /// The magic number is not the one of gzip.
  NotGzip,
  /// The compression method is not deflate.
  UnsupportedMethod,
  /// The header has a CRC-16 of its own, which does not match.
  ChecksumMismatch,
}

impl GzipHeader {
  /// Reads the header at the start of `bytes`.
  ///
  /// A field counts as soon as its bytes are there, so a wrong magic number is told before a missing rest.
  /// Unknown flags are ignored, as `java.util.zip.GZIPInputStream` does.
  #[must_use]
  pub const fn read(bytes: &[u8]) -> Self {
    let length = bytes.len();
    if length < 2 {
      Self::Truncated
    } else if bytes[0] != ID1 || bytes[1] != ID2 {
      Self::NotGzip
    } else if length < 3 {
      Self::Truncated
    } else if bytes[2] != DEFLATE {
      Self::UnsupportedMethod
    } else if length < FIXED_LENGTH {
      Self::Truncated
    } else {
      Self::read_optional_fields(bytes, bytes[3])
    }
  }

  /// Returns the length of the header when another member follows, where `bytes` are the ones after a trailer.
  ///
  /// Anything else that follows is no part of the payload and is not an error. Bytes that are too few for a
  /// member are no member, whatever they are.
  #[must_use]
  pub const fn read_following(bytes: &[u8]) -> Option<usize> {
    if bytes.len() <= FRAME_LENGTH {
      return None;
    }
    match Self::read(bytes) {
      | Self::Complete(length) => Some(length),
      | Self::Truncated | Self::NotGzip | Self::UnsupportedMethod | Self::ChecksumMismatch => None,
    }
  }

  const fn read_optional_fields(bytes: &[u8], flags: u8) -> Self {
    match Self::after_extra(bytes, flags & FEXTRA != 0) {
      | None => Self::Truncated,
      | Some(extra_end) => match Self::after_text(bytes, extra_end, flags & FNAME != 0) {
        | None => Self::Truncated,
        | Some(name_end) => match Self::after_text(bytes, name_end, flags & FCOMMENT != 0) {
          | None => Self::Truncated,
          | Some(end) => Self::read_checksum(bytes, end, flags & FHCRC != 0),
        },
      },
    }
  }

  const fn after_extra(bytes: &[u8], present: bool) -> Option<usize> {
    if !present {
      return Some(FIXED_LENGTH);
    }
    if bytes.len() - FIXED_LENGTH < 2 {
      return None;
    }
    let start = FIXED_LENGTH + 2;
    let length = Self::two_bytes(bytes, FIXED_LENGTH) as usize;
    if bytes.len() - start < length {
      None
    } else {
      Some(start + length)
    }
  }

  /// Skips a text from `start` with the zero byte that ends it.
  const fn after_text(bytes: &[u8], start: usize, present: bool) -> Option<usize> {
    if !present {
      return Some(start);
    }
    let mut index = start;
    while index < bytes.len() && bytes[index] != 0 {
      index += 1;
    }
    if index < bytes.len() {
      Some(index + 1)
    } else {
      None
    }
  }

  const fn read_checksum(bytes: &[u8], end: usize, present: bool) -> Self {
    if !present {
      Self::Complete(end)
    } else if bytes.len() - end < 2 {
      Self::Truncated
    } else if Self::two_bytes(bytes, end) == Crc32::EMPTY.update_prefix(bytes, end).value() as u16 {
      Self::Complete(end + 2)
    } else {
      Self::ChecksumMismatch
    }
  }

  const fn two_bytes(bytes: &[u8], at: usize) -> u16 {
    bytes[at] as u16 + bytes[at + 1] as u16 * 256
  }
}
