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

//! One field of a Protobuf message.

use super::{ProtoKey, Varint, WireType};

/// A field read from a Protobuf message: its key and where its value lies.
///
/// A varint value is kept in `value`; a length-delimited value occupies
/// `bytes[value_start..value_end]`. A group, which only an unknown field can be, spans
/// `bytes[value_start..value_end]` up to and including its end-group key.
/// `value_end` is the start of the following field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtoField {
  /// The field key.
  pub key: ProtoKey,
  /// The varint value, or the length of a length-delimited value.
  pub value: u64,
  /// The first byte of a length-delimited or fixed-width value.
  pub value_start: usize,
  /// The index just past the value.
  pub value_end: usize,
}

impl ProtoField {
  /// The deepest nesting of groups that is skipped, protobuf-java's default recursion limit
  /// (`CodedInputStream.DEFAULT_RECURSION_LIMIT`).
  pub const MAX_GROUP_DEPTH: usize = 100;

  /// Reads the field starting at `start`; `None` when the key or the value is malformed or
  /// runs past the end of `bytes`, for a lone end-group key, and for a group whose end-group
  /// keys do not match its start keys.
  #[must_use]
  pub fn read(bytes: &[u8], start: usize) -> Option<Self> {
    match Varint::decode(bytes, start) {
      | Some(key_read) => match ProtoKey::decode(key_read.value) {
        | Some(key) => Self::value(bytes, key, key_read.next),
        | None => None,
      },
      | None => None,
    }
  }

  fn value(bytes: &[u8], key: ProtoKey, after_key: usize) -> Option<Self> {
    match key.wire_type() {
      | WireType::StartGroup => Self::group(bytes, key, after_key),
      | WireType::EndGroup => None,
      | _ => Self::scalar(bytes, key, after_key),
    }
  }

  /// Skips a group as protobuf-java's `skipField` does for an unknown field: nested groups must
  /// close with an end-group key of their own field number.
  fn group(bytes: &[u8], key: ProtoKey, start: usize) -> Option<Self> {
    let mut open = [0_u32; Self::MAX_GROUP_DEPTH];
    open[0] = key.field();
    let mut state = Some((1_usize, start));
    while let Some((depth, position)) = state {
      if depth == 0 {
        break;
      }
      state = Self::group_step(bytes, &mut open, depth, position);
    }
    match state {
      | Some((_, end)) => Some(Self { key, value: 0, value_start: start, value_end: end }),
      | None => None,
    }
  }

  /// Reads the key at `position` inside a group `depth` deep: the next depth and position.
  fn group_step(
    bytes: &[u8],
    open: &mut [u32; Self::MAX_GROUP_DEPTH],
    depth: usize,
    position: usize,
  ) -> Option<(usize, usize)> {
    match Varint::decode(bytes, position) {
      | Some(read) => match ProtoKey::decode(read.value) {
        | Some(inner) => Self::group_key(bytes, open, depth, inner, read.next),
        | None => None,
      },
      | None => None,
    }
  }

  fn group_key(
    bytes: &[u8],
    open: &mut [u32; Self::MAX_GROUP_DEPTH],
    depth: usize,
    inner: ProtoKey,
    after_key: usize,
  ) -> Option<(usize, usize)> {
    match inner.wire_type() {
      | WireType::StartGroup => {
        if depth == Self::MAX_GROUP_DEPTH {
          None
        } else {
          open[depth] = inner.field();
          Some((depth + 1, after_key))
        }
      },
      | WireType::EndGroup => {
        if open[depth - 1] == inner.field() {
          Some((depth - 1, after_key))
        } else {
          None
        }
      },
      | _ => match Self::scalar(bytes, inner, after_key) {
        | Some(field) => Some((depth, field.value_end)),
        | None => None,
      },
    }
  }

  fn scalar(bytes: &[u8], key: ProtoKey, after_key: usize) -> Option<Self> {
    match key.wire_type() {
      | WireType::Varint => match Varint::decode(bytes, after_key) {
        | Some(value) => Some(Self { key, value: value.value, value_start: after_key, value_end: value.next }),
        | None => None,
      },
      | WireType::LengthDelimited => match Varint::decode(bytes, after_key) {
        | Some(length) => Self::delimited(bytes, key, length.value, length.next),
        | None => None,
      },
      | WireType::Fixed64 => Self::fixed(bytes, key, after_key, 8),
      | WireType::Fixed32 => Self::fixed(bytes, key, after_key, 4),
      | WireType::StartGroup | WireType::EndGroup => None,
    }
  }

  fn delimited(bytes: &[u8], key: ProtoKey, length: u64, start: usize) -> Option<Self> {
    // Protobuf lengths use the low 32 bits and reject a negative signed length.
    let length = length as u32 as u64;
    if length > i32::MAX as u64 || length > (bytes.len() - start) as u64 {
      return None;
    }
    let end = start + length as usize;
    Some(Self { key, value: length, value_start: start, value_end: end })
  }

  fn fixed(bytes: &[u8], key: ProtoKey, start: usize, width: usize) -> Option<Self> {
    if bytes.len() - start < width {
      return None;
    }
    Some(Self { key, value: width as u64, value_start: start, value_end: start + width })
  }
}
