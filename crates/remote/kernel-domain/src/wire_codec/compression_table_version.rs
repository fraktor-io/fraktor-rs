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

//! The table version in a compression advertisement and its acknowledgement
//! (`ArteryMessageSerializer.scala:233-244`, `ArteryControlFormats.proto:43,56`).

/// A compression table version, a `Byte` on both sides that crosses the wire as a `uint32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionTableVersion {
  value: i8,
}

impl CompressionTableVersion {
  /// The version `value`.
  #[must_use]
  pub const fn new(value: i8) -> Self {
    Self { value }
  }

  /// The version in the varint `raw`, whose low 32 bits are the JVM's `int`; `None` when that `int` is
  /// outside `-128..=127`.
  #[must_use]
  pub const fn from_wire(raw: u64) -> Option<Self> {
    let version = raw as u32 as i32;
    if version < i8::MIN as i32 {
      return None;
    }
    if version > i8::MAX as i32 {
      return None;
    }
    Some(Self { value: version as i8 })
  }

  /// The varint of the version: a negative one keeps the sign bits of the JVM's `int`, 32 in all.
  #[must_use]
  pub const fn to_wire(self) -> u64 {
    self.value as i32 as u32 as u64
  }

  /// The version number.
  #[must_use]
  pub const fn value(self) -> i8 {
    self.value
  }
}
