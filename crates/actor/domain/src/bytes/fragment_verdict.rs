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

//! What becomes of a fragment that was read.

#[cfg(test)]
#[path = "fragment_verdict_test.rs"]
mod tests;

/// The answer to a fragment of a serialized byte string.
///
/// Corresponds to `ByteStrings.apply` and `ByteString2.apply` of Apache Pekko
/// v2.0.0 (`ByteString.scala:950-962` and `:1085-1101`), and to the check of the
/// first fragment in the constructor of `ByteStrings` (`:1545-1546`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum FragmentVerdict {
  /// The fragment holds bytes of the byte string.
  Keep,
  /// The fragment is empty and adds nothing.
  LeaveOut,
  /// The fragment is an empty first one of three or more, where Pekko throws an
  /// `IllegalArgumentException` once every fragment is read.
  Refuse,
}

impl FragmentVerdict {
  /// Decides on the fragment at `index` of `count`, which has `length` bytes.
  #[must_use]
  pub const fn decide(count: i32, index: i32, length: usize) -> Self {
    if length > 0 {
      Self::Keep
    } else if count > 2 && index == 0 {
      Self::Refuse
    } else {
      Self::LeaveOut
    }
  }
}
