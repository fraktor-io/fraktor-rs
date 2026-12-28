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

//! Protobuf field keys (`field_number << 3 | wire_type`).

use super::WireType;

/// A decoded Protobuf field key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtoKey {
  field: u32,
  wire_type: WireType,
}

impl ProtoKey {
  /// The largest field number Protobuf allows.
  pub const MAX_FIELD: u32 = 536_870_911;

  /// A key; `None` for field number zero or one above [`Self::MAX_FIELD`].
  #[must_use]
  pub const fn new(field: u32, wire_type: WireType) -> Option<Self> {
    if field == 0 || field > Self::MAX_FIELD {
      return None;
    }
    Some(Self { field, wire_type })
  }

  /// Splits the low 32 bits of the tag varint, as Protobuf's `readTag` does.
  #[must_use]
  pub fn decode(raw: u64) -> Option<Self> {
    let field = (raw as u32) / 8;
    if field == 0 {
      return None;
    }
    match WireType::from_bits(raw % 8) {
      | Some(wire_type) => Some(Self { field, wire_type }),
      | None => None,
    }
  }

  /// The varint value of the key.
  #[must_use]
  pub fn raw(self) -> u64 {
    self.field as u64 * 8 + self.wire_type.bits()
  }

  /// The field number.
  #[must_use]
  pub const fn field(self) -> u32 {
    self.field
  }

  /// The wire type.
  #[must_use]
  pub const fn wire_type(self) -> WireType {
    self.wire_type
  }
}
