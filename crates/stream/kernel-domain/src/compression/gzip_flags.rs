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

//! The FLG byte of a gzip header (`GzipDecompressor.scala:50-54`, RFC 1952 §2.3.1,
//! `io_inflate.qnt` `gzipFlagSet`).

const FHCRC: u8 = 2;
const FEXTRA: u8 = 4;
const FNAME: u8 = 8;
const FCOMMENT: u8 = 16;

/// The optional header parts a gzip member declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GzipFlags {
  flags: u8,
}

impl GzipFlags {
  /// Reads the FLG byte.
  #[must_use]
  pub const fn new(flags: u8) -> Self {
    Self { flags }
  }

  /// Returns `true` when `bit` is set in the FLG byte.
  #[must_use]
  pub const fn is_set(self, bit: u8) -> bool {
    self.flags & bit != 0
  }

  /// An extra field follows the fixed header (`flags & 4`).
  #[must_use]
  pub const fn has_extra(self) -> bool {
    self.is_set(FEXTRA)
  }

  /// A zero-terminated file name follows (`flags & 8`).
  #[must_use]
  pub const fn has_name(self) -> bool {
    self.is_set(FNAME)
  }

  /// A zero-terminated comment follows (`flags & 16`).
  #[must_use]
  pub const fn has_comment(self) -> bool {
    self.is_set(FCOMMENT)
  }

  /// A CRC-16 of the header follows (`flags & 2`).
  #[must_use]
  pub const fn has_header_crc(self) -> bool {
    self.is_set(FHCRC)
  }
}
