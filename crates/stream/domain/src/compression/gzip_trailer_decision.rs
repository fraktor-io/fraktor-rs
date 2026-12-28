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

//! The check of a gzip member trailer (`GzipDecompressor.scala:65-72`, `io_inflate.qnt`
//! `gzipTrailerAccepted`).

/// What the gzip decoder does with the CRC-32 and ISIZE fields after a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GzipTrailerDecision {
  /// Both fields match; the next member's header is read.
  Accept,
  /// The CRC-32 differs (`Corrupt data (CRC32 checksum error)`).
  CrcMismatch,
  /// The size differs (`Corrupt GZIP trailer ISIZE`).
  SizeMismatch,
}

impl GzipTrailerDecision {
  /// Tests the CRC-32 before reading ISIZE.
  #[must_use]
  pub const fn checksum_matches(read_crc: u32, crc: u32) -> bool {
    read_crc == crc
  }

  /// Decides on the trailer fields `read_crc` and `read_size` of a member whose inflated bytes
  /// have the checksum `crc` and number `bytes_written`; the size is compared modulo 2^32.
  #[must_use]
  pub const fn decide(read_crc: u32, crc: u32, read_size: u32, bytes_written: u64) -> Self {
    if !Self::checksum_matches(read_crc, crc) {
      Self::CrcMismatch
    } else if read_size != (bytes_written as u32) {
      Self::SizeMismatch
    } else {
      Self::Accept
    }
  }
}
