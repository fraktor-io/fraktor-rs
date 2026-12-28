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

//! The error for a serialized byte string that cannot be written or read.

use core::error;
use core::fmt;

/// Why [`ByteString::to_serialized_bytes`](super::ByteString::to_serialized_bytes)
/// or [`ByteString::from_serialized_bytes`](super::ByteString::from_serialized_bytes)
/// failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SerializationProxyError {
  /// The first byte names no representation. Mirrors the
  /// `IllegalArgumentException` of Pekko's `Companion`.
  InvalidIdentity(u8),
  /// The input ends before the last part is complete. Mirrors the
  /// `java.io.EOFException` that `readInt` and `readFully` throw.
  EndOfStream,
  /// The length of a part is negative. Mirrors the
  /// `NegativeArraySizeException` of the array allocated for the part.
  NegativeLength(i32),
  /// There are three or more parts and the first is empty. Mirrors the
  /// `IllegalArgumentException` that Pekko's `ByteStrings` throws.
  EmptyFirstPart,
  /// A length to write does not fit in an `i32`. Pekko cannot get here: a Java
  /// array is never that long.
  LengthOverflow(usize),
}

impl fmt::Display for SerializationProxyError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidIdentity(identity) => write!(formatter, "Invalid serialization id {}", identity.cast_signed()),
      | Self::EndOfStream => formatter.write_str("end of stream"),
      | Self::NegativeLength(length) => write!(formatter, "negative length {length}"),
      | Self::EmptyFirstPart => formatter.write_str("bytestrings.head must not be empty"),
      | Self::LengthOverflow(length) => write!(formatter, "length {length} does not fit in 32 bits"),
    }
  }
}

impl error::Error for SerializationProxyError {}
