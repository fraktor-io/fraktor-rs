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

//! The trailer of a gzip member (RFC 1952 section 2.3.1).

use super::Crc32;

#[cfg(test)]
#[path = "gzip_trailer_test.rs"]
mod tests;

/// What the bytes after the deflate data of a member are.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GzipTrailer {
  /// CRC32 and ISIZE are the ones of the decompressed bytes.
  Valid,
  /// The bytes end inside the trailer.
  Truncated,
  /// CRC32 or ISIZE is another one.
  Mismatch,
}

impl GzipTrailer {
  /// The bytes of CRC32 and ISIZE.
  pub const LENGTH: usize = 8;

  /// Reads the trailer at the start of `bytes`, for a member of `length` decompressed bytes with `checksum`.
  ///
  /// CRC32 comes first, so a wrong one is told before a missing ISIZE. ISIZE is the length modulo 2^32.
  #[must_use]
  pub const fn read(bytes: &[u8], checksum: Crc32, length: u64) -> Self {
    if bytes.len() < 4 {
      Self::Truncated
    } else if Self::four_bytes(bytes, 0) != checksum.value() {
      Self::Mismatch
    } else if bytes.len() < Self::LENGTH {
      Self::Truncated
    } else if Self::four_bytes(bytes, 4) != length as u32 {
      Self::Mismatch
    } else {
      Self::Valid
    }
  }

  const fn four_bytes(bytes: &[u8], at: usize) -> u32 {
    let low = bytes[at] as u32 + bytes[at + 1] as u32 * 0x100;
    low + bytes[at + 2] as u32 * 0x1_0000 + bytes[at + 3] as u32 * 0x100_0000
  }
}
