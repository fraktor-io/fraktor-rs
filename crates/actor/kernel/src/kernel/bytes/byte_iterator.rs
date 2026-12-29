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

//! An iterator over the bytes of one or more byte arrays.

mod byte_iterator_input_stream;
mod byte_order;

pub use byte_iterator_input_stream::ByteIteratorInputStream;
pub use byte_order::ByteOrder;

use alloc::{vec, vec::Vec};

use crate::kernel::{
  bytes::byte_string::{ByteChunk, ByteString},
  sync::Arc,
};

#[cfg(test)]
#[path = "byte_iterator_test.rs"]
mod tests;

/// Yields the bytes of one or more byte arrays in order, consuming them.
///
/// Mirrors `org.apache.pekko.util.ByteIterator`, both its single-array form
/// (`ByteArrayIterator`) and its form over several arrays
/// (`MultiByteArrayIterator`). Searching consumes the iterator up to and
/// including the byte it finds, as Pekko's does, so each search that should
/// start from the beginning needs a new iterator.
#[derive(Clone, Debug)]
pub struct ByteIterator {
  // Never holds an empty chunk, so the iterator has a next byte exactly when
  // `current` is still in range.
  chunks: Vec<ByteChunk>,
  current: usize,
  offset: usize,
}

impl ByteIterator {
  /// Creates an iterator over a copy of `bytes`.
  ///
  /// Corresponds to Pekko's `ByteArrayIterator(array)`.
  #[must_use]
  pub fn from_array(bytes: &[u8]) -> Self {
    Self::over_arrays(vec![Arc::from(bytes)])
  }

  /// Creates an iterator over the bytes of `arrays`, one array after another.
  pub(crate) fn over_arrays(arrays: Vec<Arc<[u8]>>) -> Self {
    let chunks = arrays.into_iter().filter(|array| !array.is_empty()).map(ByteChunk::full).collect();
    Self { chunks, current: 0, offset: 0 }
  }

  /// Creates an iterator over the bytes of `chunks`, one chunk after another.
  pub(crate) fn over_chunks(chunks: Vec<ByteChunk>) -> Self {
    Self { chunks, current: 0, offset: 0 }
  }

  /// Returns whether a byte is left to read.
  ///
  /// Corresponds to Pekko's `hasNext`.
  #[must_use]
  pub fn has_next(&self) -> bool {
    self.current < self.chunks.len()
  }

  /// Returns the next byte without consuming it, or `None` when no byte is
  /// left.
  ///
  /// Corresponds to Pekko's `head`, which throws where this returns `None`.
  #[must_use]
  pub fn head(&self) -> Option<u8> {
    self.chunks.get(self.current).map(|chunk| chunk.as_slice()[self.offset])
  }

  /// Returns an iterator over the bytes from `from` to `until`, counted from
  /// the current position. A range past the end is cut at the end.
  ///
  /// Corresponds to Pekko's `slice(from, until)`.
  #[must_use]
  pub fn slice(mut self, from: usize, until: usize) -> Self {
    self.skip_bytes(from);
    self.prefix(until.saturating_sub(from))
  }

  /// Splits the bytes left into the longest prefix whose bytes all satisfy
  /// `pred`, and the rest.
  ///
  /// Corresponds to Pekko's `span(p)`.
  #[must_use]
  pub fn span(mut self, mut pred: impl FnMut(u8) -> bool) -> (Self, Self) {
    let count = self.clone().take_while(|&byte| pred(byte)).count();
    let prefix = self.prefix(count);
    self.skip_bytes(count);
    (prefix, self)
  }

  /// Moves up to `len` bytes into `dest` from index `start` on, never past
  /// the end of `dest`, and returns how many it moved.
  ///
  /// Corresponds to Pekko's `copyToArray(xs, start, len)`.
  pub fn copy_to_array(&mut self, dest: &mut [u8], start: usize, len: usize) -> usize {
    let count = len.min(dest.len().saturating_sub(start));
    if count == 0 {
      return 0;
    }
    self.copy_into(&mut dest[start..start + count])
  }

  /// Reads the next `dest.len()` bytes into `dest`. When fewer bytes are left
  /// it returns `None` and consumes nothing.
  ///
  /// Corresponds to Pekko's `getBytes(xs, offset, n)` over `xs[offset..offset
  /// + n]`, which throws `NoSuchElementException` where this returns `None`.
  pub fn get_bytes_into(&mut self, dest: &mut [u8]) -> Option<()> {
    if self.remaining_up_to(dest.len()) < dest.len() {
      return None;
    }
    self.copy_into(dest);
    Some(())
  }

  /// Reads the next `n` bytes. When fewer bytes are left it returns `None`
  /// and consumes nothing.
  ///
  /// Corresponds to Pekko's `getBytes(n)`.
  pub fn get_bytes(&mut self, n: usize) -> Option<Vec<u8>> {
    if self.remaining_up_to(n) < n {
      return None;
    }
    let mut bytes = vec![0_u8; n];
    self.copy_into(&mut bytes);
    Some(bytes)
  }

  /// Reads the next `n` bytes as a byte string that shares the arrays. When
  /// fewer bytes are left it returns `None` and consumes nothing.
  ///
  /// Corresponds to Pekko's `getByteString(n)`.
  pub fn get_byte_string(&mut self, n: usize) -> Option<ByteString> {
    if self.remaining_up_to(n) < n {
      return None;
    }
    let bytes = ByteString::from_chunks(self.prefix(n).chunks);
    self.skip_bytes(n);
    Some(bytes)
  }

  /// Returns a stream that reads from this iterator: what the stream reads,
  /// the iterator no longer yields.
  ///
  /// Corresponds to Pekko's `asInputStream`.
  pub fn as_input_stream(&mut self) -> ByteIteratorInputStream<'_> {
    ByteIteratorInputStream::new(self)
  }

  // The first `count` bytes left, at most, as an iterator over the same
  // arrays.
  fn prefix(&self, count: usize) -> Self {
    let mut chunks = Vec::new();
    let mut left = count;
    let mut offset = self.offset;
    for chunk in self.chunks.get(self.current..).unwrap_or_default() {
      if left == 0 {
        break;
      }
      let take = (chunk.len() - offset).min(left);
      chunks.push(chunk.range(offset, take));
      left -= take;
      offset = 0;
    }
    Self::over_chunks(chunks)
  }

  /// Returns how many bytes are left to read.
  ///
  /// Saturates at `usize::MAX` when the arrays left hold more bytes than a
  /// `usize` can count, which concatenating shared arrays can reach on a
  /// 32-bit target.
  pub(crate) fn remaining(&self) -> usize {
    self.remaining_up_to(usize::MAX)
  }

  /// Returns how many bytes are left to read, counting at most `limit`.
  ///
  /// Stops reading the array lengths once `limit` is reached, so a short read
  /// does not walk every array left.
  pub(crate) fn remaining_up_to(&self, limit: usize) -> usize {
    let lengths = self.chunks.get(self.current..).unwrap_or_default().iter().map(|chunk| chunk.len());
    remaining_of(lengths, self.offset, limit)
  }

  /// Consumes the iterator up to the first byte equal to `elem`, and returns
  /// that byte's index counted from the iterator's position when this search
  /// is called.
  ///
  /// Corresponds to Pekko's `indexOf(elem)`, which returns `-1` instead of
  /// `None` when no byte matches.
  pub fn index_of(&mut self, elem: u8) -> Option<usize> {
    self.index_of_from(elem, 0)
  }

  /// Skips `from` bytes, then consumes the iterator up to the first byte equal
  /// to `elem`, and returns that byte's index counted from the iterator's
  /// position when this search is called, so the skipped bytes count too.
  ///
  /// Corresponds to both of Pekko's `indexOf(elem, from)` overloads, which
  /// return `-1` instead of `None` when no byte matches.
  pub fn index_of_from(&mut self, elem: u8, from: usize) -> Option<usize> {
    self.index_where(|byte| byte == elem, from)
  }

  // Pekko's `indexWhere(p, from)`: the index counts the skipped bytes too.
  fn index_where(&mut self, predicate: impl Fn(u8) -> bool, from: usize) -> Option<usize> {
    let mut index = 0;
    while index < from && self.next().is_some() {
      index += 1;
    }
    for byte in self.by_ref() {
      if predicate(byte) {
        return Some(index);
      }
      index += 1;
    }
    None
  }

  /// Reads the next two bytes as an `i16` in `byte_order`.
  ///
  /// Corresponds to Pekko's `getShort(implicit byteOrder)`. When fewer than two
  /// bytes are left it returns `None` and consumes nothing, as Pekko's
  /// `ByteArrayIterator` throws `NoSuchElementException` before it reads.
  pub fn get_short(&mut self, byte_order: ByteOrder) -> Option<i16> {
    self.read_number(byte_order).map(i16::from_be_bytes)
  }

  /// Reads the next four bytes as an `i32` in `byte_order`.
  ///
  /// Corresponds to Pekko's `getInt(implicit byteOrder)`. When fewer than four
  /// bytes are left it returns `None` and consumes nothing.
  pub fn get_int(&mut self, byte_order: ByteOrder) -> Option<i32> {
    self.read_number(byte_order).map(i32::from_be_bytes)
  }

  /// Reads the next eight bytes as an `i64` in `byte_order`.
  ///
  /// Corresponds to Pekko's `getLong(implicit byteOrder)`. When fewer than
  /// eight bytes are left it returns `None` and consumes nothing.
  pub fn get_long(&mut self, byte_order: ByteOrder) -> Option<i64> {
    self.read_number(byte_order).map(i64::from_be_bytes)
  }

  /// Reads the next four bytes as an `f32` in `byte_order`.
  ///
  /// Corresponds to Pekko's `getFloat(implicit byteOrder)`. When fewer than
  /// four bytes are left it returns `None` and consumes nothing.
  pub fn get_float(&mut self, byte_order: ByteOrder) -> Option<f32> {
    self.read_number(byte_order).map(f32::from_be_bytes)
  }

  /// Reads the next eight bytes as an `f64` in `byte_order`.
  ///
  /// Corresponds to Pekko's `getDouble(implicit byteOrder)`. When fewer than
  /// eight bytes are left it returns `None` and consumes nothing.
  pub fn get_double(&mut self, byte_order: ByteOrder) -> Option<f64> {
    self.read_number(byte_order).map(f64::from_be_bytes)
  }

  /// Reads `dest.len()` numbers of 2 bytes each, in `byte_order`, into
  /// `dest`. When fewer bytes are left it returns `None` and consumes
  /// nothing.
  ///
  /// Corresponds to Pekko's `getShorts(xs, offset, n)` over `xs[offset..offset + n]`.
  pub fn get_shorts(&mut self, dest: &mut [i16], byte_order: ByteOrder) -> Option<()> {
    if self.remaining_up_to(dest.len().saturating_mul(2)) < dest.len().saturating_mul(2) {
      return None;
    }
    for slot in dest {
      *slot = self.read_number(byte_order).map(i16::from_be_bytes)?;
    }
    Some(())
  }

  /// Reads `dest.len()` numbers of 4 bytes each, in `byte_order`, into
  /// `dest`. When fewer bytes are left it returns `None` and consumes
  /// nothing.
  ///
  /// Corresponds to Pekko's `getInts(xs, offset, n)` over `xs[offset..offset + n]`.
  pub fn get_ints(&mut self, dest: &mut [i32], byte_order: ByteOrder) -> Option<()> {
    if self.remaining_up_to(dest.len().saturating_mul(4)) < dest.len().saturating_mul(4) {
      return None;
    }
    for slot in dest {
      *slot = self.read_number(byte_order).map(i32::from_be_bytes)?;
    }
    Some(())
  }

  /// Reads `dest.len()` numbers of 8 bytes each, in `byte_order`, into
  /// `dest`. When fewer bytes are left it returns `None` and consumes
  /// nothing.
  ///
  /// Corresponds to Pekko's `getLongs(xs, offset, n)` over `xs[offset..offset + n]`.
  pub fn get_longs(&mut self, dest: &mut [i64], byte_order: ByteOrder) -> Option<()> {
    if self.remaining_up_to(dest.len().saturating_mul(8)) < dest.len().saturating_mul(8) {
      return None;
    }
    for slot in dest {
      *slot = self.read_number(byte_order).map(i64::from_be_bytes)?;
    }
    Some(())
  }

  /// Reads `dest.len()` numbers of 4 bytes each, in `byte_order`, into
  /// `dest`. When fewer bytes are left it returns `None` and consumes
  /// nothing.
  ///
  /// Corresponds to Pekko's `getFloats(xs, offset, n)` over `xs[offset..offset + n]`.
  pub fn get_floats(&mut self, dest: &mut [f32], byte_order: ByteOrder) -> Option<()> {
    if self.remaining_up_to(dest.len().saturating_mul(4)) < dest.len().saturating_mul(4) {
      return None;
    }
    for slot in dest {
      *slot = self.read_number(byte_order).map(f32::from_be_bytes)?;
    }
    Some(())
  }

  /// Reads `dest.len()` numbers of 8 bytes each, in `byte_order`, into
  /// `dest`. When fewer bytes are left it returns `None` and consumes
  /// nothing.
  ///
  /// Corresponds to Pekko's `getDoubles(xs, offset, n)` over `xs[offset..offset + n]`.
  pub fn get_doubles(&mut self, dest: &mut [f64], byte_order: ByteOrder) -> Option<()> {
    if self.remaining_up_to(dest.len().saturating_mul(8)) < dest.len().saturating_mul(8) {
      return None;
    }
    for slot in dest {
      *slot = self.read_number(byte_order).map(f64::from_be_bytes)?;
    }
    Some(())
  }

  // Reads the next `N` bytes, most significant first, across array boundaries.
  // Leaves the iterator untouched when fewer than `N` bytes are left.
  fn read_number<const N: usize>(&mut self, byte_order: ByteOrder) -> Option<[u8; N]> {
    let mut bytes = [0_u8; N];
    let (current, offset) = (self.current, self.offset);
    if self.copy_into(&mut bytes) < N {
      (self.current, self.offset) = (current, offset);
      return None;
    }
    if byte_order == ByteOrder::LittleEndian {
      bytes.reverse();
    }
    Some(bytes)
  }

  /// Moves up to `buffer.len()` bytes into `buffer`, and returns how many it
  /// moved.
  pub(crate) fn copy_into(&mut self, buffer: &mut [u8]) -> usize {
    let mut copied = 0;
    while copied < buffer.len() && self.has_next() {
      let slice = self.chunks[self.current].as_slice();
      let count = (slice.len() - self.offset).min(buffer.len() - copied);
      buffer[copied..copied + count].copy_from_slice(&slice[self.offset..self.offset + count]);
      copied += count;
      self.advance(count);
    }
    copied
  }

  /// Moves past up to `count` bytes, and returns how many it moved past.
  pub(crate) fn skip_bytes(&mut self, count: usize) -> usize {
    let mut skipped = 0;
    while skipped < count && self.has_next() {
      let step = (self.chunks[self.current].len() - self.offset).min(count - skipped);
      skipped += step;
      self.advance(step);
    }
    skipped
  }

  // Moves past `count` bytes of the current array, which has at least that
  // many left, and onto the next array when this one is used up.
  fn advance(&mut self, count: usize) {
    self.offset += count;
    if self.offset == self.chunks[self.current].len() {
      self.current += 1;
      self.offset = 0;
    }
  }
}

impl Iterator for ByteIterator {
  type Item = u8;

  fn next(&mut self) -> Option<u8> {
    let byte = *self.chunks.get(self.current)?.as_slice().get(self.offset)?;
    self.advance(1);
    Some(byte)
  }
}

// The bytes left in arrays of `lengths`, the first of which is read up to
// `offset`, counting at most `limit` without overflowing.
fn remaining_of(mut lengths: impl Iterator<Item = usize>, offset: usize, limit: usize) -> usize {
  if limit == 0 {
    return 0;
  }
  let mut total = match lengths.next() {
    | Some(first) => first - offset,
    | None => return 0,
  };
  while total < limit {
    match lengths.next() {
      | Some(length) => total = total.saturating_add(length),
      | None => break,
    }
  }
  total.min(limit)
}
