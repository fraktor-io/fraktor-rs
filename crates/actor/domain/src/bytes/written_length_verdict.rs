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

//! Whether a length can be written in 32 bits.

#[cfg(test)]
#[path = "written_length_verdict_test.rs"]
mod tests;

/// The answer to a length, or a number of fragments, that is to be written.
///
/// Corresponds to the `Int` that `writeToOutputStream` of Apache Pekko v2.0.0
/// writes (`ByteString.scala:555-558` and `:1785-1788`). A Java array is never
/// longer, so Pekko has no counterpart of `Overflow`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum WrittenLengthVerdict {
  /// The length as it is written.
  Fits(i32),
  /// The length is larger than `i32::MAX`.
  Overflow,
}

impl WrittenLengthVerdict {
  /// Decides on `length`.
  #[must_use]
  pub const fn decide(length: usize) -> Self {
    if length <= i32::MAX.cast_unsigned() as usize {
      Self::Fits((length as u32).cast_signed())
    } else {
      Self::Overflow
    }
  }
}
