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

//! Arguments of `InputStream.read(array, begin, length)` (`InputStreamSinkStage.scala:158-164`).

/// A read into `array_length` bytes starting at `begin` for at most `length` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadRequest {
  /// Length of the destination array.
  pub array_length: i32,
  /// First index of the destination to write.
  pub begin: i32,
  /// Most bytes to read.
  pub length: i32,
}

impl ReadRequest {
  /// Records the arguments of one read.
  #[must_use]
  pub const fn new(array_length: i32, begin: i32, length: i32) -> Self {
    Self { array_length, begin, length }
  }

  /// Returns `true` when the read may proceed: a non-empty array and `[begin, begin + length)`
  /// inside it (`InputStreamSinkStage.scala:158-160`).
  #[must_use]
  pub const fn is_valid(self) -> bool {
    self.array_length > 0
      && self.begin >= 0
      && self.length >= 0
      && self.begin <= self.array_length
      && self.length <= self.array_length - self.begin
  }
}
