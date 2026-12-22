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

//! A stream that writes into a [`ByteStringBuilder`].

use super::ByteStringBuilder;

/// Writes bytes at the end of a [`ByteStringBuilder`] as a stream.
///
/// Mirrors the `java.io.OutputStream` that Pekko's
/// `ByteStringBuilder.asOutputStream` returns.
#[derive(Debug)]
pub struct ByteStringBuilderOutputStream<'a> {
  builder: &'a mut ByteStringBuilder,
}

impl<'a> ByteStringBuilderOutputStream<'a> {
  pub(super) fn new(builder: &'a mut ByteStringBuilder) -> Self {
    Self { builder }
  }

  /// Writes the low eight bits of `byte`.
  ///
  /// Corresponds to Java's `OutputStream.write(int)`.
  pub fn write(&mut self, byte: i32) {
    self.builder.put_byte(byte as u8);
  }

  /// Writes `bytes[offset..offset + length]`.
  ///
  /// Corresponds to Java's `OutputStream.write(bytes, off, len)`.
  ///
  /// # Panics
  ///
  /// Panics when the range does not lie inside `bytes`, where Java throws an
  /// `IndexOutOfBoundsException`.
  pub fn write_range(&mut self, bytes: &[u8], offset: usize, length: usize) {
    self.builder.put_bytes(&bytes[offset..offset + length]);
  }
}
