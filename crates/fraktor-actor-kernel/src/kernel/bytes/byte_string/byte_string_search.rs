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

//! Searching and matching on a [`ByteString`]: the positions of a byte or of a
//! run of bytes, and whether the bytes begin or end with a run.

use super::ByteString;

impl ByteString {
  /// Returns the index of the first byte in `from..to` equal to `elem`.
  ///
  /// Corresponds to Pekko's `indexOf(elem, from, to)`, with `None` for its
  /// `-1`. A `to` past the end searches to the end.
  #[must_use]
  pub fn index_of_range(&self, elem: u8, from: usize, to: usize) -> Option<usize> {
    self.index_of_from(elem, from).filter(|&index| index < to)
  }

  /// Returns the index of the last byte equal to `elem`.
  ///
  /// Corresponds to Pekko's `lastIndexOf(elem)`, with `None` for its `-1`.
  #[must_use]
  pub fn last_index_of(&self, elem: u8) -> Option<usize> {
    self.last_index_of_from(elem, usize::MAX)
  }

  /// Returns the index of the last byte at or before `end` equal to `elem`,
  /// searching backward from `end`. An `end` past the last index searches
  /// the whole byte string.
  ///
  /// Corresponds to Pekko's `lastIndexOf(elem, end)`, with `None` for its
  /// `-1`.
  ///
  /// `end` is a `usize`, so a negative `end` does not compile. This stands in
  /// for the `lastIndexOf(elem, -1)` checks of Pekko v2.0.0's `ByteStringSpec`
  /// "lastIndexOf from" (L821-L873) and "lastIndexOf (specialized)"
  /// (L886-L933), where every such call answers `-1`:
  ///
  /// ```compile_fail
  /// use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  ///
  /// ByteString::from_string("abc").last_index_of_from(b'a', -1);
  /// ```
  ///
  /// The same code with a non-negative `end` compiles and runs, so the example
  /// above fails only because `end` is negative:
  ///
  /// ```
  /// use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  ///
  /// assert_eq!(ByteString::from_string("abc").last_index_of_from(b'a', 0), Some(0));
  /// ```
  #[must_use]
  pub fn last_index_of_from(&self, elem: u8, end: usize) -> Option<usize> {
    let mut found = None;
    let mut index = 0_usize;
    for slice in self.as_byte_slices() {
      for &byte in slice {
        if index > end {
          return found;
        }
        if byte == elem {
          found = Some(index);
        }
        index += 1;
      }
    }
    found
  }

  /// Returns whether `slice` appears in this byte string.
  ///
  /// Corresponds to Pekko's `containsSlice(slice)`.
  #[must_use]
  pub fn contains_slice(&self, slice: &[u8]) -> bool {
    self.index_of_slice(slice).is_some()
  }

  /// Returns the index at which `slice` first appears.
  ///
  /// Corresponds to Pekko's `indexOfSlice(slice)`, with `None` for its `-1`.
  /// An empty `slice` appears at `0`.
  #[must_use]
  pub fn index_of_slice(&self, slice: &[u8]) -> Option<usize> {
    self.index_of_slice_from(slice, 0)
  }

  /// Returns the first index at or after `from` at which `slice` appears.
  ///
  /// Corresponds to Pekko's `indexOfSlice(slice, from)`, with `None` for its
  /// `-1`. An empty `slice` appears at `from` when `from` is at most the
  /// length.
  #[must_use]
  pub fn index_of_slice_from(&self, slice: &[u8], from: usize) -> Option<usize> {
    let len = self.len();
    if slice.is_empty() {
      return (from <= len).then_some(from);
    }
    let last_start = len.checked_sub(slice.len())?;
    self.with_contiguous(|bytes| (from..=last_start).find(|&start| bytes[start..].starts_with(slice)))
  }

  /// Returns the index at which `slice` last appears.
  ///
  /// Corresponds to Pekko's `lastIndexOfSlice(slice)`, with `None` for its
  /// `-1`. An empty `slice` appears at the length.
  #[must_use]
  pub fn last_index_of_slice(&self, slice: &[u8]) -> Option<usize> {
    self.last_index_of_slice_from(slice, usize::MAX)
  }

  /// Returns the last index at or before `end` at which `slice` appears.
  ///
  /// Corresponds to Pekko's `lastIndexOfSlice(slice, end)`, with `None` for
  /// its `-1`. An empty `slice` appears at `end`, or at the length when `end`
  /// passes it.
  ///
  /// `end` is a `usize`, so a negative `end` does not compile. This stands in
  /// for the `lastIndexOfSlice(slice, -1)` checks of Pekko v2.0.0's
  /// `ByteStringSpec` "lastIndexOfSlice" (L1397) and "lastIndexOfSlice
  /// (specialized)" (L1461), where the call answers `-1`:
  ///
  /// ```compile_fail
  /// use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  ///
  /// ByteString::from_string("abc").last_index_of_slice_from(b"a", -1);
  /// ```
  ///
  /// The same code with a non-negative `end` compiles and runs, so the example
  /// above fails only because `end` is negative:
  ///
  /// ```
  /// use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  ///
  /// assert_eq!(ByteString::from_string("abc").last_index_of_slice_from(b"a", 0), Some(0));
  /// ```
  #[must_use]
  pub fn last_index_of_slice_from(&self, slice: &[u8], end: usize) -> Option<usize> {
    let len = self.len();
    if slice.is_empty() {
      return Some(end.min(len));
    }
    let last_start = len.checked_sub(slice.len())?.min(end);
    self.with_contiguous(|bytes| (0..=last_start).rev().find(|&start| bytes[start..].starts_with(slice)))
  }

  /// Returns whether this byte string starts with `bytes`.
  ///
  /// Corresponds to Pekko's `startsWith(bytes)`.
  #[must_use]
  pub fn starts_with(&self, bytes: &[u8]) -> bool {
    self.starts_with_at(bytes, 0)
  }

  /// Returns whether `bytes` appears at `offset`.
  ///
  /// Corresponds to Pekko's `startsWith(bytes, offset)`.
  #[must_use]
  pub fn starts_with_at(&self, bytes: &[u8], offset: usize) -> bool {
    self.len().checked_sub(offset).is_some_and(|rest| rest >= bytes.len()) && self.matches_at(offset, bytes)
  }

  /// Returns whether this byte string ends with `bytes`.
  ///
  /// Corresponds to Pekko's `endsWith(bytes)`.
  #[must_use]
  pub fn ends_with(&self, bytes: &[u8]) -> bool {
    self.len().checked_sub(bytes.len()).is_some_and(|start| self.matches_at(start, bytes))
  }

  // Whether the bytes from `start` on begin with `needle`; `start +
  // needle.len()` is at most the length.
  fn matches_at(&self, start: usize, needle: &[u8]) -> bool {
    self.slice(start, start + needle.len()).iterator().eq(needle.iter().copied())
  }

  // Runs `f` over the bytes as one slice: the shared array itself when there is
  // at most one part, otherwise one copy made for the whole search, so that a
  // search does not read the bytes again for each candidate.
  fn with_contiguous<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
    let mut parts = self.as_byte_slices();
    match (parts.next(), parts.next()) {
      | (None, _) => f(&[]),
      | (Some(only), None) => f(only),
      | _ => f(&self.to_vec()),
    }
  }
}
