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

//! The head of one element in DER, the form of certificates and keys (X.690, 8.1 and 10.1).

/// The largest number of bytes that a length may take. No certificate or key is as long as four gigabytes.
const MAX_LENGTH_BYTES: usize = 4;

/// The tag of an element, and where its content lies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DerElement {
  /// The identifier octet: the class, the form, and the number of the tag.
  pub tag: u8,
  /// Where the content starts, counted from the identifier octet.
  pub start: usize,
  /// Where the content ends. The next element starts here.
  pub end: usize,
}

impl DerElement {
  /// Reads the element at the start of `bytes`, which may go on after it.
  ///
  /// Returns `None` when `bytes` ends too early, when the tag has a number above 30, and when the length is
  /// indefinite or takes more bytes than it needs.
  #[must_use]
  pub const fn read(bytes: &[u8]) -> Option<Self> {
    if bytes.len() < 2 || bytes[0] % 32 == 31 {
      return None;
    }
    let (start, length) = if bytes[1] < 128 {
      (2, bytes[1] as usize)
    } else {
      let count = (bytes[1] - 128) as usize;
      if count == 0 || count > MAX_LENGTH_BYTES || bytes.len() - 2 < count || bytes[2] == 0 {
        return None;
      }
      let length = Self::long_length(bytes, count);
      if length < 128 {
        return None;
      }
      (2 + count, length)
    };
    if bytes.len() - start < length {
      return None;
    }
    Some(Self { tag: bytes[0], start, end: start + length })
  }

  /// The number in the `count` bytes after the first two, the most significant one first.
  const fn long_length(bytes: &[u8], count: usize) -> usize {
    let mut length = 0;
    let mut index = 0;
    while index < count {
      length = length * 256 + bytes[2 + index] as usize;
      index += 1;
    }
    length
  }
}
