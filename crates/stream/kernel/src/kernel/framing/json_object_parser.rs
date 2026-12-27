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

//! `JsonObjectParser` (`impl/JsonObjectParser.scala:60-182`).

use alloc::{format, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::framing::OuterByteClass;

use super::FramingError;

/// Finds complete JSON objects in a growing byte buffer. Objects may be separated by whitespace or
/// commas, or be the elements of a top-level array.
#[derive(Debug, Clone)]
pub struct JsonObjectParser {
  maximum_object_length: i64,
  buffer: Vec<u8>,
  pos: usize,
  start: usize,
  depth: i32,
  completed_object: bool,
  in_string_expression: bool,
  in_backslash_escape: bool,
}

impl Default for JsonObjectParser {
  fn default() -> Self {
    Self::new(i32::MAX)
  }
}

impl JsonObjectParser {
  /// A parser that fails on objects longer than `maximum_object_length` bytes.
  #[must_use]
  pub fn new(maximum_object_length: i32) -> Self {
    Self {
      maximum_object_length: i64::from(maximum_object_length),
      buffer: Vec::new(),
      pos: 0,
      start: 0,
      depth: 0,
      completed_object: false,
      in_string_expression: false,
      in_backslash_escape: false,
    }
  }

  /// Appends `input` to the buffer (`offer`).
  pub fn offer(&mut self, input: &ByteString) {
    self.buffer.drain(..self.start);
    for fragment in input.as_non_empty_byte_slices() {
      self.buffer.extend_from_slice(fragment);
    }
    self.pos -= self.start;
    self.start = 0;
  }

  /// Returns `true` when the buffer holds no bytes (`isEmpty`, `JsonObjectParser.scala:86`).
  ///
  /// The bytes of an object returned by [`Self::poll`] stay in the buffer until the next
  /// [`Self::offer`], so this is `true` only before the first non-empty offer.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.buffer.is_empty()
  }

  /// Returns `true` when the buffer may end here: outside any object (`canComplete`).
  #[must_use]
  pub const fn can_complete(&self) -> bool {
    self.depth == 0
  }

  /// Returns the next complete object, or `None` when more bytes are needed (`poll`).
  ///
  /// # Errors
  /// Returns a [`FramingError`] for bytes between objects that are not whitespace, `,`, `[` or
  /// `]`, and for an object longer than the maximum.
  pub fn poll(&mut self) -> Result<Option<ByteString>, FramingError> {
    if !self.seek_object()? || self.pos == 0 || self.start == self.pos {
      return Ok(None);
    }
    let object = ByteString::from_array(&self.buffer, self.start, self.pos - self.start);
    self.start = self.pos;
    Ok(Some(object))
  }

  fn seek_object(&mut self) -> Result<bool, FramingError> {
    self.completed_object = false;
    let size = self.buffer.len();
    if size == 0 {
      return Ok(false);
    }
    self.skip_to_next_object(size)?;
    let pos = i64::try_from(self.pos).unwrap_or(i64::MAX);
    let max_index = (pos + self.maximum_object_length).min(i64::from(i32::MAX));
    let max_index = usize::try_from(max_index).unwrap_or(usize::MAX);
    while self.pos < size && self.pos < max_index && !self.completed_object {
      self.proceed(self.buffer[self.pos]);
      self.pos += 1;
    }
    if self.pos >= max_index {
      return Err(FramingError::new(format!(
        "JSON element exceeded maximumObjectLength ({} bytes)!",
        self.maximum_object_length
      )));
    }
    Ok(self.completed_object)
  }

  fn skip_to_next_object(&mut self, size: usize) -> Result<(), FramingError> {
    while self.pos < size && self.depth == 0 {
      match OuterByteClass::classify(self.buffer[self.pos]) {
        | OuterByteClass::Skip => self.start += 1,
        | OuterByteClass::ObjectStart => self.depth = 1,
        | OuterByteClass::Invalid => {
          return Err(FramingError::new(format!(
            "Invalid JSON encountered at position [{}] of [{}]",
            self.pos,
            ByteString::from_array(&self.buffer, 0, size).decode_string()
          )));
        },
      }
      self.pos += 1;
    }
    Ok(())
  }

  fn proceed(&mut self, input: u8) {
    if self.in_string_expression {
      match input {
        | b'"' => {
          self.in_string_expression = self.in_backslash_escape;
          self.in_backslash_escape = false;
        },
        | b'\\' => self.in_backslash_escape = !self.in_backslash_escape,
        | _ => self.in_backslash_escape = false,
      }
    } else {
      match input {
        | b'"' => self.in_string_expression = true,
        | b'{' => self.depth += 1,
        | b'}' => {
          self.depth -= 1;
          self.completed_object = self.depth == 0;
        },
        | _ => {},
      }
    }
  }
}
