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

//! Protobuf wire types used by `ArteryControlFormats.proto`.

/// The low three bits of a Protobuf field key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireType {
  /// `0`: a varint (`uint32`, `uint64`, `int32`).
  Varint,
  /// `1`: eight bytes.
  Fixed64,
  /// `2`: a length-delimited value (`string`, `bytes`, a nested message).
  LengthDelimited,
  /// `3`: the start of a group, read only to skip it as an unknown field.
  StartGroup,
  /// `4`: the end of a group.
  EndGroup,
  /// `5`: four bytes.
  Fixed32,
}

impl WireType {
  /// The wire type of the three low bits of a key; `6` and `7` are not defined.
  #[must_use]
  pub const fn from_bits(bits: u64) -> Option<Self> {
    match bits {
      | 0 => Some(Self::Varint),
      | 1 => Some(Self::Fixed64),
      | 2 => Some(Self::LengthDelimited),
      | 3 => Some(Self::StartGroup),
      | 4 => Some(Self::EndGroup),
      | 5 => Some(Self::Fixed32),
      | _ => None,
    }
  }

  /// The three low bits of a key with this wire type.
  #[must_use]
  pub const fn bits(self) -> u64 {
    match self {
      | Self::Varint => 0,
      | Self::Fixed64 => 1,
      | Self::LengthDelimited => 2,
      | Self::StartGroup => 3,
      | Self::EndGroup => 4,
      | Self::Fixed32 => 5,
    }
  }
}
