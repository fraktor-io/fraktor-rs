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

//! Base-128 varints of the Protobuf wire format.

use super::VarintRead;

/// Encodes and decodes unsigned Protobuf varints of at most ten bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Varint;

impl Varint {
  /// The longest varint of a 64-bit value.
  pub const MAX_WIDTH: usize = 10;

  /// Reads the varint at `start`; `None` when the input ends inside it or no byte terminates it
  /// within ten bytes. Unsigned 64-bit fields use the whole value. Tags and lengths use its
  /// low 32 bits.
  #[must_use]
  pub fn decode(bytes: &[u8], start: usize) -> Option<VarintRead> {
    let mut value: u64 = 0;
    let mut shift: u32 = 0;
    let mut index = start;
    let mut width: usize = 0;
    while width < Self::MAX_WIDTH {
      if index >= bytes.len() {
        return None;
      }
      let byte = bytes[index];
      value |= ((byte % 128) as u64) << shift;
      shift += 7;
      index += 1;
      width += 1;
      if byte < 128 {
        return Some(VarintRead { value, next: index });
      }
    }
    None
  }

  /// Writes `value` into `out` and returns the number of bytes written.
  #[must_use]
  pub fn encode(value: u64, out: &mut [u8; 10]) -> usize {
    let mut rest = value;
    let mut width: usize = 0;
    while rest >= 128 && width < Self::MAX_WIDTH - 1 {
      out[width] = (rest % 128) as u8 + 128;
      rest /= 128;
      width += 1;
    }
    out[width] = rest as u8;
    width + 1
  }
}
