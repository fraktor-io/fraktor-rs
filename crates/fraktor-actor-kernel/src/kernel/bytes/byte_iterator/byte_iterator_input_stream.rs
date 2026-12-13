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

//! A stream that reads the bytes of a [`ByteIterator`], sharing its position.

use super::ByteIterator;
use crate::kernel::bytes::byte_string::IndexOutOfBoundsError;

/// Reads the bytes of a [`ByteIterator`] as a stream. What the stream reads,
/// the iterator no longer yields, so streams made one after another from the
/// same iterator continue where the last one stopped.
///
/// Mirrors the `java.io.InputStream` that Pekko's `ByteIterator.asInputStream`
/// returns.
#[derive(Debug)]
pub struct ByteIteratorInputStream<'a> {
  bytes: &'a mut ByteIterator,
}

impl<'a> ByteIteratorInputStream<'a> {
  pub(super) fn new(bytes: &'a mut ByteIterator) -> Self {
    Self { bytes }
  }

  /// Reads the next byte, or returns `None` at the end of the stream.
  ///
  /// Corresponds to Java's `InputStream.read()`, which returns `-1` where
  /// this returns `None`.
  pub fn read(&mut self) -> Option<u8> {
    self.bytes.next()
  }

  /// Reads up to `length` bytes into `buffer[offset..offset + length]` and
  /// returns how many it read, or returns `None` at the end of the stream. A
  /// zero `length` reads `Some(0)` without looking for the end of the stream.
  ///
  /// Corresponds to Java's `InputStream.read(buffer, off, len)`.
  ///
  /// # Errors
  ///
  /// Returns [`IndexOutOfBoundsError`] when the range does not lie inside
  /// `buffer`, where Java throws an `IndexOutOfBoundsException`. The stream
  /// does not move.
  pub fn read_range(
    &mut self,
    buffer: &mut [u8],
    offset: usize,
    length: usize,
  ) -> Result<Option<usize>, IndexOutOfBoundsError> {
    let end = offset.checked_add(length).filter(|end| *end <= buffer.len()).ok_or(IndexOutOfBoundsError)?;
    if length == 0 {
      Ok(Some(0))
    } else if self.bytes.has_next() {
      Ok(Some(self.bytes.copy_into(&mut buffer[offset..end])))
    } else {
      Ok(None)
    }
  }

  /// Moves past up to `count` bytes without reading them, and returns how
  /// many it moved past.
  ///
  /// Corresponds to Java's `InputStream.skip(n)`.
  pub fn skip(&mut self, count: usize) -> usize {
    self.bytes.skip_bytes(count)
  }
}
