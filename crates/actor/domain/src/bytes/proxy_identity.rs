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

//! The first byte of a serialized byte string, which names its representation.

#[cfg(test)]
#[path = "proxy_identity_test.rs"]
mod tests;

/// The representation that the first byte of a serialized byte string names.
///
/// Corresponds to the `SerializationIdentity` of each `Companion` of Apache Pekko
/// v2.0.0 (`ByteString.scala:170`, `:527`, `:1049` and `:1071`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ProxyIdentity {
  /// One fragment that is a part of an array.
  ByteString1,
  /// One fragment that is a whole array.
  ByteString1C,
  /// Fragments behind their number.
  ByteStrings,
  /// Two fragments.
  ByteString2,
}

impl ProxyIdentity {
  /// Returns the representation that `identity` names, or `None` where Pekko's
  /// `Companion` throws an `IllegalArgumentException` (`ByteString.scala:2165-2172`).
  #[must_use]
  pub const fn from_byte(identity: u8) -> Option<Self> {
    match identity {
      | 0 => Some(Self::ByteString1),
      | 1 => Some(Self::ByteString1C),
      | 2 => Some(Self::ByteStrings),
      | 3 => Some(Self::ByteString2),
      | _ => None,
    }
  }

  /// Returns the byte that names the representation.
  #[must_use]
  pub const fn to_byte(self) -> u8 {
    match self {
      | Self::ByteString1 => 0,
      | Self::ByteString1C => 1,
      | Self::ByteStrings => 2,
      | Self::ByteString2 => 3,
    }
  }

  /// Returns the representation of a byte string with `fragments` fragments, none
  /// of them empty (`ByteString.scala:948-962`). `is_whole_array` tells whether a
  /// single one is all of its array.
  #[must_use]
  pub const fn of_fragments(fragments: usize, is_whole_array: bool) -> Self {
    match fragments {
      | 0 => Self::ByteString1C,
      | 1 => {
        if is_whole_array {
          Self::ByteString1C
        } else {
          Self::ByteString1
        }
      },
      | 2 => Self::ByteString2,
      | _ => Self::ByteStrings,
    }
  }

  /// Returns the number of fragments that follow, or `None` when the number itself
  /// comes first (`ByteString.scala:1051-1052`).
  #[must_use]
  pub const fn fixed_count(self) -> Option<i32> {
    match self {
      | Self::ByteString1 | Self::ByteString1C => Some(1),
      | Self::ByteString2 => Some(2),
      | Self::ByteStrings => None,
    }
  }
}
