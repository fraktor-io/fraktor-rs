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

//! The check of the fixed gzip header fields (`GzipDecompressor.scala:47-49`, `io_inflate.qnt`
//! `gzipHeaderAccepted`).

const ID1: u8 = 0x1F;
const ID2: u8 = 0x8B;
const DEFLATE_METHOD: u8 = 8;

/// What the gzip decoder does with the magic bytes and the compression method of a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GzipHeaderDecision {
  /// The header starts a deflate member.
  Accept,
  /// The magic bytes are wrong (`Not in GZIP format`).
  NotGzip,
  /// The method is not deflate (`Unsupported GZIP compression method`).
  UnsupportedMethod,
}

impl GzipHeaderDecision {
  /// Tests the first magic byte without waiting for the rest of the header.
  #[must_use]
  pub const fn first_magic_matches(byte: u8) -> bool {
    byte == ID1
  }

  /// Tests the second magic byte before reading the compression method.
  #[must_use]
  pub const fn second_magic_matches(byte: u8) -> bool {
    byte == ID2
  }

  /// Decides on the first three header bytes; the magic is checked before the method.
  #[must_use]
  pub const fn decide(id1: u8, id2: u8, method: u8) -> Self {
    if !Self::first_magic_matches(id1) || !Self::second_magic_matches(id2) {
      Self::NotGzip
    } else if method != DEFLATE_METHOD {
      Self::UnsupportedMethod
    } else {
      Self::Accept
    }
  }
}
