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

//! Writes Protobuf fields with the zero-dependency codec of the domain.

use alloc::vec::Vec;

use fraktor_remote_kernel_domain::envelope_header::{ProtoKey, Varint, WireType};

#[cfg(test)]
#[path = "proto_writer_test.rs"]
mod tests;

/// Appends Protobuf fields to a buffer.
#[derive(Debug, Default)]
pub struct ProtoWriter {
  bytes: Vec<u8>,
}

impl ProtoWriter {
  /// An empty message.
  #[must_use]
  pub const fn new() -> Self {
    Self { bytes: Vec::new() }
  }

  /// Appends a varint field. The field number is checked at compile time.
  ///
  /// ```compile_fail
  /// use fraktor_remote_kernel::kernel::control::ProtoWriter;
  /// ProtoWriter::new().varint::<0>(1);
  /// ```
  pub fn varint<const FIELD: u32>(&mut self, value: u64) {
    let key = const { Self::key(FIELD, WireType::Varint) };
    self.raw_varint(key.raw());
    self.raw_varint(value);
  }

  /// Appends a length-delimited field. The field number is checked at compile time.
  ///
  /// ```compile_fail
  /// use fraktor_remote_kernel::kernel::control::ProtoWriter;
  /// ProtoWriter::new().bytes::<536_870_912>(b"value");
  /// ```
  pub fn bytes<const FIELD: u32>(&mut self, value: &[u8]) {
    let key = const { Self::key(FIELD, WireType::LengthDelimited) };
    self.raw_varint(key.raw());
    self.raw_varint(value.len() as u64);
    self.bytes.extend_from_slice(value);
  }

  /// Appends a length-delimited field whose content `write` appends to this buffer, so that a nested
  /// message needs no buffer of its own. The bytes are the ones that [`Self::bytes`] writes.
  pub(crate) fn nested<const FIELD: u32>(&mut self, write: impl FnOnce(&mut Self)) {
    let key = const { Self::key(FIELD, WireType::LengthDelimited) };
    self.raw_varint(key.raw());
    // The length precedes the content. Most lengths take one byte; a wider one moves the content.
    let at = self.bytes.len();
    self.bytes.push(0);
    write(self);
    let start = at + 1;
    let end = self.bytes.len();
    let mut length = [0_u8; Varint::MAX_WIDTH];
    let width = Varint::encode((end - start) as u64, &mut length);
    self.bytes.resize(end + width - 1, 0);
    self.bytes.copy_within(start..end, at + width);
    self.bytes[at..at + width].copy_from_slice(&length[..width]);
  }

  /// Appends a `double` field, eight bytes in little-endian order. The field number is checked at
  /// compile time.
  ///
  /// ```compile_fail
  /// use fraktor_remote_kernel::kernel::control::ProtoWriter;
  /// ProtoWriter::new().double::<0>(1.0);
  /// ```
  pub fn double<const FIELD: u32>(&mut self, value: f64) {
    let key = const { Self::key(FIELD, WireType::Fixed64) };
    self.raw_varint(key.raw());
    self.bytes.extend_from_slice(&value.to_le_bytes());
  }

  /// The encoded message.
  #[must_use]
  pub fn finish(self) -> Vec<u8> {
    self.bytes
  }

  const fn key(field: u32, wire_type: WireType) -> ProtoKey {
    match ProtoKey::new(field, wire_type) {
      | Some(key) => key,
      | None => panic!("Protobuf field number must be in 1..=536870911"),
    }
  }

  fn raw_varint(&mut self, value: u64) {
    let mut out = [0_u8; Varint::MAX_WIDTH];
    let width = Varint::encode(value, &mut out);
    self.bytes.extend_from_slice(&out[..width]);
  }
}
