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

//! `ZstdDictionary` (`scaladsl/compression/ZstdDictionary.scala`, `javadsl/compression/ZstdDictionary.java`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

/// A zstd dictionary with an optional level for compression and an optional slice; a value with
/// structural equality that owns a copy of its bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ZstdDictionary {
  dictionary: ByteString,
  level: Option<i32>,
  offset: Option<i32>,
  length: Option<i32>,
}

impl ZstdDictionary {
  /// The whole dictionary without a level (`ZstdDictionary(dictionary)`).
  #[must_use]
  pub fn new(dictionary: ByteString) -> Self {
    Self::from_parts(dictionary, None, None, None)
  }

  /// The whole dictionary digested at `level` for compression (`ZstdDictionary(dictionary, level)`).
  #[must_use]
  pub fn with_level(dictionary: ByteString, level: i32) -> Self {
    Self::from_parts(dictionary, Some(level), None, None)
  }

  /// The `length` bytes from `offset`, digested at `level` (`ZstdDictionary(dictionary, level,
  /// offset, length)`).
  #[must_use]
  pub fn slice(dictionary: ByteString, level: i32, offset: i32, length: i32) -> Self {
    Self::from_parts(dictionary, Some(level), Some(offset), Some(length))
  }

  /// A copy of `bytes` (`ZstdDictionary(Array[Byte])`); later changes to `bytes` have no effect.
  #[must_use]
  pub fn from_bytes(bytes: &[u8]) -> Self {
    Self::new(ByteString::from_array(bytes, 0, bytes.len()))
  }

  /// The UTF-8 bytes of `text` (`ZstdDictionary(String)`).
  #[must_use]
  pub fn from_text(text: &str) -> Self {
    Self::new(ByteString::from_string(text))
  }

  /// A dictionary with any combination of the optional parts, as the Java constructor with
  /// nullable `Integer`s allows; the operators reject an offset without a length.
  #[must_use]
  pub const fn from_parts(
    dictionary: ByteString,
    level: Option<i32>,
    offset: Option<i32>,
    length: Option<i32>,
  ) -> Self {
    Self { dictionary, level, offset, length }
  }

  /// The dictionary bytes.
  #[must_use]
  pub const fn dictionary(&self) -> &ByteString {
    &self.dictionary
  }

  /// The compression level of a digested dictionary.
  #[must_use]
  pub const fn level(&self) -> Option<i32> {
    self.level
  }

  /// The start of the slice.
  #[must_use]
  pub const fn offset(&self) -> Option<i32> {
    self.offset
  }

  /// The length of the slice.
  #[must_use]
  pub const fn length(&self) -> Option<i32> {
    self.length
  }
}
