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

//! Whether a byte string has the bytes of a number at an offset.

#[cfg(test)]
#[path = "numeric_read_verdict_test.rs"]
mod tests;

/// The answer to a read of a number from a byte string.
///
/// Corresponds to `checkReadBounds` of Apache Pekko v2.0.0
/// (`ByteString.scala:2938-2942`), which `readShortBE` and the five other reads
/// (`ByteString.scala:2951-3019`) call first.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum NumericReadVerdict {
  /// Every byte of the number is there.
  Readable,
  /// The number passes the end, where Pekko throws an
  /// `IndexOutOfBoundsException`.
  OutOfBounds,
}

impl NumericReadVerdict {
  /// Decides the read of `size` bytes from `offset` on in a byte string of `len`
  /// bytes.
  ///
  /// The end of the read is never computed, so an offset near `usize::MAX` does
  /// not wrap around.
  #[must_use]
  pub const fn decide(len: usize, offset: usize, size: usize) -> Self {
    if size <= len && offset <= len - size {
      Self::Readable
    } else {
      Self::OutOfBounds
    }
  }
}
