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

//! Whether the bytes of a fragment are there behind its length.

#[cfg(test)]
#[path = "fragment_length_verdict_test.rs"]
mod tests;

/// The answer to a length that was read in front of a fragment.
///
/// Corresponds to `ByteString1C.readFromInputStream` of Apache Pekko v2.0.0
/// (`ByteString.scala:172-177`): an array of that length is made, then filled.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum FragmentLengthVerdict {
  /// This many bytes belong to the fragment, and all of them are there.
  Complete(usize),
  /// The length is negative, where Pekko throws a `NegativeArraySizeException`.
  Negative,
  /// The input ends before the fragment does, where Pekko throws an
  /// `EOFException`.
  EndOfStream,
}

impl FragmentLengthVerdict {
  /// Decides on a `length` with `remaining` bytes behind it. How many bytes are
  /// left over does not matter.
  #[must_use]
  pub const fn decide(length: i32, remaining: usize) -> Self {
    if length < 0 {
      return Self::Negative;
    }
    let length = length.cast_unsigned() as usize;
    if length <= remaining {
      Self::Complete(length)
    } else {
      Self::EndOfStream
    }
  }
}
