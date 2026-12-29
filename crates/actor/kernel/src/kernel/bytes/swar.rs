// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright 2024 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Multi-byte reads and writes at an offset of a byte array.
//!
//! Mirrors the reads and writes of `org.apache.pekko.util.SWARUtil`, which is
//! `private[pekko]`. Pekko reads through a `VarHandle` view of the array and has
//! a second set of functions, `getLongBEWithoutMethodHandle` and so on, for a
//! JVM without that API. Both give the same results. Rust has one way to read a
//! slice, so the functions named after a byte order stand for both, and the
//! functions that take a [`ByteOrder`] choose between them, as Pekko's do on
//! such a JVM.
//!
//! As in Pekko, a caller checks the bounds first. An access past the end of the
//! array panics, where Pekko throws an `IndexOutOfBoundsException`.

use super::byte_iterator::ByteOrder;

#[cfg(test)]
#[path = "swar_test.rs"]
mod tests;

/// Reads the 8 bytes from `index` on in `byte_order`.
pub(crate) fn get_long(array: &[u8], index: usize, byte_order: ByteOrder) -> i64 {
  match byte_order {
    | ByteOrder::BigEndian => get_long_be(array, index),
    | ByteOrder::LittleEndian => get_long_le(array, index),
  }
}

/// Reads the 4 bytes from `index` on in `byte_order`.
pub(crate) fn get_int(array: &[u8], index: usize, byte_order: ByteOrder) -> i32 {
  match byte_order {
    | ByteOrder::BigEndian => get_int_be(array, index),
    | ByteOrder::LittleEndian => get_int_le(array, index),
  }
}

/// Reads the 2 bytes from `index` on in `byte_order`.
pub(crate) fn get_short(array: &[u8], index: usize, byte_order: ByteOrder) -> i16 {
  match byte_order {
    | ByteOrder::BigEndian => get_short_be(array, index),
    | ByteOrder::LittleEndian => get_short_le(array, index),
  }
}

/// Writes the 8 bytes of `value` from `index` on in `byte_order`.
pub(crate) fn put_long(array: &mut [u8], index: usize, value: i64, byte_order: ByteOrder) {
  match byte_order {
    | ByteOrder::BigEndian => put_long_be(array, index, value),
    | ByteOrder::LittleEndian => put_long_le(array, index, value),
  }
}

/// Writes the 4 bytes of `value` from `index` on in `byte_order`.
pub(crate) fn put_int(array: &mut [u8], index: usize, value: i32, byte_order: ByteOrder) {
  match byte_order {
    | ByteOrder::BigEndian => put_int_be(array, index, value),
    | ByteOrder::LittleEndian => put_int_le(array, index, value),
  }
}

/// Writes the low 16 bits of `value` from `index` on in `byte_order`.
pub(crate) fn put_short(array: &mut [u8], index: usize, value: i32, byte_order: ByteOrder) {
  match byte_order {
    | ByteOrder::BigEndian => put_short_be(array, index, value),
    | ByteOrder::LittleEndian => put_short_le(array, index, value),
  }
}

/// Reads the 8 bytes from `index` on, most significant first.
pub(crate) fn get_long_be(array: &[u8], index: usize) -> i64 {
  i64::from_be_bytes(bytes_at(array, index))
}

/// Reads the 8 bytes from `index` on, least significant first.
pub(crate) fn get_long_le(array: &[u8], index: usize) -> i64 {
  i64::from_le_bytes(bytes_at(array, index))
}

/// Reads the 4 bytes from `index` on, most significant first.
pub(crate) fn get_int_be(array: &[u8], index: usize) -> i32 {
  i32::from_be_bytes(bytes_at(array, index))
}

/// Reads the 4 bytes from `index` on, least significant first.
pub(crate) fn get_int_le(array: &[u8], index: usize) -> i32 {
  i32::from_le_bytes(bytes_at(array, index))
}

/// Reads the 2 bytes from `index` on, most significant first.
pub(crate) fn get_short_be(array: &[u8], index: usize) -> i16 {
  i16::from_be_bytes(bytes_at(array, index))
}

/// Reads the 2 bytes from `index` on, least significant first.
pub(crate) fn get_short_le(array: &[u8], index: usize) -> i16 {
  i16::from_le_bytes(bytes_at(array, index))
}

/// Writes the 8 bytes of `value` from `index` on, most significant first.
pub(crate) fn put_long_be(array: &mut [u8], index: usize, value: i64) {
  put_bytes_at(array, index, value.to_be_bytes());
}

/// Writes the 8 bytes of `value` from `index` on, least significant first.
pub(crate) fn put_long_le(array: &mut [u8], index: usize, value: i64) {
  put_bytes_at(array, index, value.to_le_bytes());
}

/// Writes the 4 bytes of `value` from `index` on, most significant first.
pub(crate) fn put_int_be(array: &mut [u8], index: usize, value: i32) {
  put_bytes_at(array, index, value.to_be_bytes());
}

/// Writes the 4 bytes of `value` from `index` on, least significant first.
pub(crate) fn put_int_le(array: &mut [u8], index: usize, value: i32) {
  put_bytes_at(array, index, value.to_le_bytes());
}

/// Writes the low 16 bits of `value` from `index` on, most significant first.
pub(crate) fn put_short_be(array: &mut [u8], index: usize, value: i32) {
  put_bytes_at(array, index, (value as i16).to_be_bytes());
}

/// Writes the low 16 bits of `value` from `index` on, least significant first.
pub(crate) fn put_short_le(array: &mut [u8], index: usize, value: i32) {
  put_bytes_at(array, index, (value as i16).to_le_bytes());
}

fn bytes_at<const N: usize>(array: &[u8], index: usize) -> [u8; N] {
  let mut bytes = [0; N];
  bytes.copy_from_slice(&array[index..index + N]);
  bytes
}

fn put_bytes_at<const N: usize>(array: &mut [u8], index: usize, bytes: [u8; N]) {
  array[index..index + N].copy_from_slice(&bytes);
}
