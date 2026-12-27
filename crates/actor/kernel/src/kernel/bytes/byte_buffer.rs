// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A fixed-capacity byte buffer with a cursor, limit and byte order.

use alloc::{vec, vec::Vec};

use super::{byte_iterator::ByteOrder, ByteBufferError};

/// A fixed-capacity buffer for pushing and reading serialized bytes.
///
/// A new buffer is in write mode. Call [`flip`](Self::flip) after writing
/// to read only the bytes that were written, in the configured byte order.
pub struct ByteBuffer {
  bytes: Vec<u8>,
  position: usize,
  limit: usize,
  order: ByteOrder,
}

impl ByteBuffer {
  /// Allocates a zero-filled buffer in big-endian order.
  pub fn allocate(capacity: usize) -> Self {
    Self { bytes: vec![0; capacity], position: 0, limit: capacity, order: ByteOrder::BigEndian }
  }

  /// Changes the byte order used to read and write multi-byte values.
  pub fn with_order(mut self, order: ByteOrder) -> Self {
    self.order = order;
    self
  }

  /// Returns the index of the next read or write.
  pub const fn position(&self) -> usize {
    self.position
  }

  /// Returns the number of bytes before the limit.
  pub const fn remaining(&self) -> usize {
    self.limit - self.position
  }

  /// Sets the limit to the current position and returns the cursor to zero.
  pub fn flip(&mut self) {
    self.limit = self.position;
    self.rewind();
  }

  /// Restores the limit to capacity and returns the cursor to zero.
  pub fn clear(&mut self) {
    self.limit = self.bytes.len();
    self.rewind();
  }

  /// Returns the cursor to zero, preserving the limit.
  pub fn rewind(&mut self) {
    self.position = 0;
  }

  /// Writes a slice at the cursor and advances it on success.
  ///
  /// # Errors
  ///
  /// Returns [`ByteBufferError::Overflow`] when `bytes` is longer than the
  /// space that remains before the limit. Nothing is written then.
  pub fn put_slice(&mut self, bytes: &[u8]) -> Result<(), ByteBufferError> {
    if bytes.len() > self.remaining() {
      return Err(ByteBufferError::Overflow);
    }
    let end = self.position + bytes.len();
    self.bytes[self.position..end].copy_from_slice(bytes);
    self.position = end;
    Ok(())
  }

  /// Returns the remaining bytes and advances to the limit.
  pub fn take_remaining(&mut self) -> &[u8] {
    let start = self.position;
    self.position = self.limit;
    &self.bytes[start..self.limit]
  }

  /// Writes one byte at the cursor.
  ///
  /// # Errors
  ///
  /// Returns [`ByteBufferError::Overflow`] when no byte remains before the
  /// limit.
  pub fn put_u8(&mut self, value: u8) -> Result<(), ByteBufferError> {
    self.put_slice(&[value])
  }

  /// Reads one byte at the cursor.
  ///
  /// # Errors
  ///
  /// Returns [`ByteBufferError::Underflow`] when no byte remains before the
  /// limit.
  pub fn get_u8(&mut self) -> Result<u8, ByteBufferError> {
    let [value] = self.take_array()?;
    Ok(value)
  }

  /// Writes a 32-bit integer in the configured byte order.
  ///
  /// # Errors
  ///
  /// Returns [`ByteBufferError::Overflow`] when fewer than four bytes remain
  /// before the limit.
  pub fn put_i32(&mut self, value: i32) -> Result<(), ByteBufferError> {
    let bytes = match self.order {
      | ByteOrder::BigEndian => value.to_be_bytes(),
      | ByteOrder::LittleEndian => value.to_le_bytes(),
    };
    self.put_slice(&bytes)
  }

  /// Reads a 32-bit integer in the configured byte order.
  ///
  /// # Errors
  ///
  /// Returns [`ByteBufferError::Underflow`] when fewer than four bytes remain
  /// before the limit.
  pub fn get_i32(&mut self) -> Result<i32, ByteBufferError> {
    let bytes = self.take_array()?;
    Ok(match self.order {
      | ByteOrder::BigEndian => i32::from_be_bytes(bytes),
      | ByteOrder::LittleEndian => i32::from_le_bytes(bytes),
    })
  }

  /// Writes a 64-bit integer in the configured byte order.
  ///
  /// # Errors
  ///
  /// Returns [`ByteBufferError::Overflow`] when fewer than eight bytes remain
  /// before the limit.
  pub fn put_i64(&mut self, value: i64) -> Result<(), ByteBufferError> {
    let bytes = match self.order {
      | ByteOrder::BigEndian => value.to_be_bytes(),
      | ByteOrder::LittleEndian => value.to_le_bytes(),
    };
    self.put_slice(&bytes)
  }

  /// Reads a 64-bit integer in the configured byte order.
  ///
  /// # Errors
  ///
  /// Returns [`ByteBufferError::Underflow`] when fewer than eight bytes remain
  /// before the limit.
  pub fn get_i64(&mut self) -> Result<i64, ByteBufferError> {
    let bytes = self.take_array()?;
    Ok(match self.order {
      | ByteOrder::BigEndian => i64::from_be_bytes(bytes),
      | ByteOrder::LittleEndian => i64::from_le_bytes(bytes),
    })
  }

  fn take_array<const SIZE: usize>(&mut self) -> Result<[u8; SIZE], ByteBufferError> {
    if SIZE > self.remaining() {
      return Err(ByteBufferError::Underflow);
    }
    let end = self.position + SIZE;
    let mut bytes = [0; SIZE];
    bytes.copy_from_slice(&self.bytes[self.position..end]);
    self.position = end;
    Ok(bytes)
  }
}
