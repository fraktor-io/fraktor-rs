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

//! A builder that assembles a [`ByteString`] from many bytes.

use alloc::vec::Vec;

use super::{ByteChunk, ByteString, ByteStringBuilderOutputStream};
use crate::kernel::bytes::byte_iterator::ByteOrder;
use crate::kernel::sync::Arc;

use core::mem;

#[cfg(test)]
#[path = "byte_string_builder_test.rs"]
mod tests;

/// Builds a [`ByteString`] by adding bytes at the end.
///
/// Mirrors `org.apache.pekko.util.ByteStringBuilder`, but only the operations
/// that assembling needs. It keeps the confirmed bytes as shared arrays and the
/// bytes added with [`add_all`](Self::add_all) as one pending block, so
/// [`append`](Self::append) shares the arrays of a byte string instead of
/// copying them, as Pekko's does.
#[derive(Debug, Default)]
pub struct ByteStringBuilder {
  // Never holds an empty chunk.
  chunks: Vec<ByteChunk>,
  // Not yet confirmed into `chunks`; copied once `append` or `result` needs it.
  pending: Vec<u8>,
}

impl ByteStringBuilder {
  /// Adds the bytes of `bytes`, in order, at the end.
  ///
  /// Corresponds to Pekko's `addAll(xs: IterableOnce[Byte])` and its alias
  /// `++=(xs: IterableOnce[Byte])`.
  pub fn add_all<I: IntoIterator<Item = u8>>(&mut self, bytes: I) -> &mut Self {
    for byte in bytes {
      self.put_byte(byte);
    }
    self
  }

  /// Adds the bytes of `bytes` at the end, sharing its arrays instead of
  /// copying them. An empty `bytes` changes nothing.
  ///
  /// Corresponds to Pekko's `addAll(bytes: ByteString)`, its alias
  /// `++=(bytes: ByteString)`, and the Java API `append(bs)`.
  pub fn append(&mut self, bytes: &ByteString) -> &mut Self {
    if bytes.arrays().is_empty() {
      return self;
    }
    self.confirm_pending();
    self.chunks.extend(bytes.arrays().iter().cloned());
    self
  }

  /// Adds one byte at the end.
  ///
  /// Corresponds to Pekko's `putByte(x)` and `+=(elem)`.
  pub fn put_byte(&mut self, byte: u8) -> &mut Self {
    self.ensure_pending_capacity(1);
    self.pending.push(byte);
    self
  }

  /// Adds the bytes of `bytes`, in order, at the end.
  ///
  /// Corresponds to Pekko's `putBytes(array)`; Pekko's `putBytes(array,
  /// start, len)` is this over `array[start..start + len]`.
  pub fn put_bytes(&mut self, bytes: &[u8]) -> &mut Self {
    self.ensure_pending_capacity(bytes.len());
    self.pending.extend_from_slice(bytes);
    self
  }

  /// Returns a stream that writes into this builder.
  ///
  /// Corresponds to Pekko's `asOutputStream`.
  pub fn as_output_stream(&mut self) -> ByteStringBuilderOutputStream<'_> {
    ByteStringBuilderOutputStream::new(self)
  }

  /// Adds the bytes of `x` in `byte_order`.
  ///
  /// Corresponds to Pekko's `putShort(x)(byteOrder)`, which takes an `Int` and
  /// writes its low two bytes.
  pub fn put_short(&mut self, x: i16, byte_order: ByteOrder) -> &mut Self {
    self.put_ordered(x.to_be_bytes(), byte_order)
  }

  /// Adds the bytes of `x` in `byte_order`.
  ///
  /// Corresponds to Pekko's `putInt(x)(byteOrder)`.
  pub fn put_int(&mut self, x: i32, byte_order: ByteOrder) -> &mut Self {
    self.put_ordered(x.to_be_bytes(), byte_order)
  }

  /// Adds the bytes of `x` in `byte_order`.
  ///
  /// Corresponds to Pekko's `putLong(x)(byteOrder)`.
  pub fn put_long(&mut self, x: i64, byte_order: ByteOrder) -> &mut Self {
    self.put_ordered(x.to_be_bytes(), byte_order)
  }

  /// Adds the `n` least significant bytes of `x` in `byte_order`.
  ///
  /// Corresponds to Pekko's `putLongPart(x, n)(byteOrder)`. As there, `n` can be
  /// more than 8: the eight bytes of `x` then repeat, because the JVM takes a
  /// `Long` shift distance modulo 64.
  ///
  /// # Panics
  ///
  /// Panics, as [`Vec::reserve`] does, when the pending bytes and `n` more need
  /// more than `isize::MAX` bytes.
  pub fn put_long_part(&mut self, x: i64, n: usize, byte_order: ByteOrder) -> &mut Self {
    let bytes = x.to_le_bytes();
    self.ensure_pending_capacity(n);
    match byte_order {
      | ByteOrder::BigEndian => self.pending.extend((0..n).rev().map(|i| bytes[i % bytes.len()])),
      | ByteOrder::LittleEndian => self.pending.extend(bytes.iter().cycle().take(n)),
    }
    self
  }

  /// Adds the raw bits of `x` in `byte_order`.
  ///
  /// Corresponds to Pekko's `putFloat(x)(byteOrder)`.
  pub fn put_float(&mut self, x: f32, byte_order: ByteOrder) -> &mut Self {
    self.put_ordered(x.to_be_bytes(), byte_order)
  }

  /// Adds the raw bits of `x` in `byte_order`.
  ///
  /// Corresponds to Pekko's `putDouble(x)(byteOrder)`.
  pub fn put_double(&mut self, x: f64, byte_order: ByteOrder) -> &mut Self {
    self.put_ordered(x.to_be_bytes(), byte_order)
  }

  /// Adds each number of `values` in `byte_order`, in order.
  ///
  /// Corresponds to Pekko's `putShorts(array, start, len)(byteOrder)` over
  /// `array[start..start + len]`.
  pub fn put_shorts(&mut self, values: &[i16], byte_order: ByteOrder) -> &mut Self {
    for value in values {
      self.put_ordered(value.to_be_bytes(), byte_order);
    }
    self
  }

  /// Adds each number of `values` in `byte_order`, in order.
  ///
  /// Corresponds to Pekko's `putInts(array, start, len)(byteOrder)` over
  /// `array[start..start + len]`.
  pub fn put_ints(&mut self, values: &[i32], byte_order: ByteOrder) -> &mut Self {
    for value in values {
      self.put_ordered(value.to_be_bytes(), byte_order);
    }
    self
  }

  /// Adds each number of `values` in `byte_order`, in order.
  ///
  /// Corresponds to Pekko's `putLongs(array, start, len)(byteOrder)` over
  /// `array[start..start + len]`.
  pub fn put_longs(&mut self, values: &[i64], byte_order: ByteOrder) -> &mut Self {
    for value in values {
      self.put_ordered(value.to_be_bytes(), byte_order);
    }
    self
  }

  /// Adds each number of `values` in `byte_order`, in order.
  ///
  /// Corresponds to Pekko's `putFloats(array, start, len)(byteOrder)` over
  /// `array[start..start + len]`.
  pub fn put_floats(&mut self, values: &[f32], byte_order: ByteOrder) -> &mut Self {
    for value in values {
      self.put_ordered(value.to_be_bytes(), byte_order);
    }
    self
  }

  /// Adds each number of `values` in `byte_order`, in order.
  ///
  /// Corresponds to Pekko's `putDoubles(array, start, len)(byteOrder)` over
  /// `array[start..start + len]`.
  pub fn put_doubles(&mut self, values: &[f64], byte_order: ByteOrder) -> &mut Self {
    for value in values {
      self.put_ordered(value.to_be_bytes(), byte_order);
    }
    self
  }

  /// Returns the number of bytes added so far.
  ///
  /// Corresponds to Pekko's `length`.
  #[must_use]
  pub fn len(&self) -> usize {
    self.chunks.iter().map(ByteChunk::len).sum::<usize>() + self.pending.len()
  }

  /// Makes room for `len` bytes in all, so that adding up to that many bytes
  /// does not grow the buffer again. Never shrinks the buffer.
  ///
  /// Corresponds to Pekko's `sizeHint(len)`.
  ///
  /// `len` is a `usize`, so a negative `len` does not compile. This stands in
  /// for `builder.sizeHint(-1)` of Pekko v2.0.0's `ByteStringSpec` "correctly
  /// handle sizeHint with value smaller than already committed bytes" (L2743),
  /// where the call throws nothing and changes nothing:
  ///
  /// ```compile_fail
  /// use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  ///
  /// let mut builder = ByteString::new_builder();
  /// builder.size_hint(-1);
  /// ```
  ///
  /// The same code with a non-negative `len` compiles and runs, so the example
  /// above fails only because `len` is negative:
  ///
  /// ```
  /// use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  ///
  /// let mut builder = ByteString::new_builder();
  /// builder.size_hint(0);
  /// ```
  pub fn size_hint(&mut self, len: usize) {
    let needed = len.saturating_sub(self.len() - self.pending.len());
    if needed > self.pending.capacity() {
      self.pending.reserve_exact(needed - self.pending.len());
    }
  }

  /// Removes every byte added so far. Byte strings returned before do not
  /// change.
  ///
  /// Corresponds to Pekko's `clear()`.
  pub fn clear(&mut self) {
    self.chunks.clear();
    self.pending.clear();
  }

  /// Returns whether no byte has been added.
  ///
  /// Corresponds to Pekko's `isEmpty`.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.chunks.is_empty() && self.pending.is_empty()
  }

  /// Returns a byte string of every byte added so far, in the order they were
  /// added. The builder can still be used after this, and a returned byte
  /// string never changes when more bytes are added.
  ///
  /// As Pekko's does, it hands over the buffer of the pending bytes without
  /// copying it when the bytes fill more than half of it; the builder then
  /// starts a new buffer for later bytes. Otherwise it copies the bytes, so
  /// that a small result does not keep a much larger buffer.
  ///
  /// Corresponds to Pekko's `result()`.
  #[must_use]
  pub fn result(&mut self) -> ByteString {
    if !self.pending.is_empty() {
      if self.pending.len() > self.pending.capacity() / 2 {
        let buffer = mem::take(&mut self.pending);
        self.chunks.push(ByteChunk::from_buffer(buffer));
      } else {
        self.confirm_pending();
      }
    }
    ByteString::from_chunks(self.chunks.clone())
  }

  // Makes room for `additional` more pending bytes, growing the buffer as
  // Pekko's `ensureTempSize` does: from 16 bytes, doubling until it fits. The
  // sizes saturate, so the doubling ends for every length.
  fn ensure_pending_capacity(&mut self, additional: usize) {
    let needed = self.pending.len().saturating_add(additional);
    let capacity = self.pending.capacity();
    if capacity >= needed && capacity != 0 {
      return;
    }
    let mut new_capacity = if capacity == 0 { 16 } else { capacity.saturating_mul(2) };
    while new_capacity < needed {
      new_capacity = new_capacity.saturating_mul(2);
    }
    self.pending.reserve_exact(new_capacity - self.pending.len());
  }

  // Adds `bytes`, given most significant first, in `byte_order`.
  fn put_ordered<const N: usize>(&mut self, bytes: [u8; N], byte_order: ByteOrder) -> &mut Self {
    self.ensure_pending_capacity(N);
    match byte_order {
      | ByteOrder::BigEndian => self.pending.extend_from_slice(&bytes),
      | ByteOrder::LittleEndian => self.pending.extend(bytes.iter().rev()),
    }
    self
  }

  // Copies the pending bytes into `chunks` as one chunk, before more chunks
  // are added, so the added bytes keep their order. The buffer stays for
  // later bytes, as Pekko's `clearTemp` keeps its temporary array.
  fn confirm_pending(&mut self) {
    if !self.pending.is_empty() {
      self.chunks.push(ByteChunk::full(Arc::from(self.pending.as_slice())));
      self.pending.clear();
    }
  }
}

impl Clone for ByteStringBuilder {
  // Keeps the spare room of the pending buffer: `result` hands the buffer over
  // only when the bytes fill more than half of it, so a clone with a tighter
  // buffer would answer a differently shaped byte string than the original.
  fn clone(&self) -> Self {
    let mut pending = Vec::with_capacity(self.pending.capacity());
    pending.extend_from_slice(&self.pending);
    Self { chunks: self.chunks.clone(), pending }
  }
}
