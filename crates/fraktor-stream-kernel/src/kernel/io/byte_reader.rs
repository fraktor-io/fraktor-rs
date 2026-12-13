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

//! `ByteStringParser.ByteReader` (`ByteStringParser.scala:185-264`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use crate::kernel::io::NeedMoreData;

/// A cursor over the buffered bytes of one parse step.
pub struct ByteReader {
  input: ByteString,
  off: usize,
}

impl ByteReader {
  /// Reads `input` from its start.
  #[must_use]
  pub const fn new(input: ByteString) -> Self {
    Self { input, off: 0 }
  }

  /// Returns `true` while unread bytes remain.
  #[must_use]
  pub fn has_remaining(&self) -> bool {
    self.off < self.input.len()
  }

  /// Returns the number of unread bytes.
  #[must_use]
  pub fn remaining_size(&self) -> usize {
    self.input.len() - self.off
  }

  /// Returns the read offset.
  #[must_use]
  pub const fn current_offset(&self) -> usize {
    self.off
  }

  /// Returns the unread bytes.
  #[must_use]
  pub fn remaining_data(&self) -> ByteString {
    self.input.drop(self.off)
  }

  pub(crate) fn remaining_contiguous(&mut self) -> &[u8] {
    // Keep the compact backing in the reader so the parser's next slice reuses it.
    if self.input.as_byte_slices().nth(1).is_some() {
      self.input = self.input.compact();
    }
    &self.input.as_byte_slices().next().expect("a ByteString has at least one slice")[self.off..]
  }

  /// Returns the bytes read so far.
  #[must_use]
  pub fn from_start_to_here(&self) -> ByteString {
    self.input.take(self.off)
  }

  /// Reads `n` bytes.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than `n` bytes remain.
  pub fn take(&mut self, n: usize) -> Result<ByteString, NeedMoreData> {
    if n <= self.remaining_size() {
      let start = self.off;
      self.off = start + n;
      Ok(self.input.slice(start, self.off))
    } else {
      Err(NeedMoreData)
    }
  }

  /// Reads every remaining byte.
  pub fn take_all(&mut self) -> ByteString {
    let rest = self.remaining_data();
    self.off = self.input.len();
    rest
  }

  /// Reads one unsigned byte.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] at the end of the buffer.
  pub fn read_byte(&mut self) -> Result<u8, NeedMoreData> {
    let byte = self.input.get(self.off).ok_or(NeedMoreData)?;
    self.off += 1;
    Ok(byte)
  }

  fn read_fixed<const N: usize>(&mut self) -> Result<[u8; N], NeedMoreData> {
    if N > self.remaining_size() {
      return Err(NeedMoreData);
    }
    let mut bytes = [0_u8; N];
    self.input.copy_to_array_from(self.off, &mut bytes, 0, N);
    self.off += N;
    Ok(bytes)
  }

  /// Reads an unsigned 16-bit little-endian value.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than 2 bytes remain.
  pub fn read_short_le(&mut self) -> Result<u16, NeedMoreData> {
    self.read_fixed::<2>().map(u16::from_le_bytes)
  }

  /// Reads a 32-bit little-endian value.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than 4 bytes remain.
  pub fn read_int_le(&mut self) -> Result<i32, NeedMoreData> {
    self.read_fixed::<4>().map(i32::from_le_bytes)
  }

  /// Reads a 64-bit little-endian value.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than 8 bytes remain.
  pub fn read_long_le(&mut self) -> Result<i64, NeedMoreData> {
    self.read_fixed::<8>().map(i64::from_le_bytes)
  }

  /// Reads an unsigned 16-bit big-endian value.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than 2 bytes remain.
  pub fn read_short_be(&mut self) -> Result<u16, NeedMoreData> {
    self.read_fixed::<2>().map(u16::from_be_bytes)
  }

  /// Reads a 32-bit big-endian value.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than 4 bytes remain.
  pub fn read_int_be(&mut self) -> Result<i32, NeedMoreData> {
    self.read_fixed::<4>().map(i32::from_be_bytes)
  }

  /// Reads a 64-bit big-endian value.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than 8 bytes remain.
  pub fn read_long_be(&mut self) -> Result<i64, NeedMoreData> {
    self.read_fixed::<8>().map(i64::from_be_bytes)
  }

  /// Skips `n` bytes.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when fewer than `n` bytes remain.
  pub fn skip(&mut self, n: usize) -> Result<(), NeedMoreData> {
    if n <= self.remaining_size() {
      self.off += n;
      Ok(())
    } else {
      Err(NeedMoreData)
    }
  }

  /// Skips bytes up to and including the next zero byte.
  ///
  /// # Errors
  /// Returns [`NeedMoreData`] when no zero byte remains.
  pub fn skip_zero_terminated_string(&mut self) -> Result<(), NeedMoreData> {
    match self.remaining_data().index_of(0) {
      | Some(terminator) => {
        self.off += terminator + 1;
        Ok(())
      },
      | None => {
        self.off = self.input.len();
        Err(NeedMoreData)
      },
    }
  }
}
