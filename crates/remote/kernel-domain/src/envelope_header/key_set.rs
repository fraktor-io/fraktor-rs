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

//! The set of field keys a message carries, for its `required` checks.

use super::ProtoKey;

/// Field keys whose raw value is below 64, as a bit set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeySet {
  bits: u64,
}

impl KeySet {
  /// No keys.
  pub const EMPTY: Self = Self { bits: 0 };
  /// `UniqueAddress`: `address = 1` (length-delimited) and `uid = 2` (varint).
  pub const UNIQUE_ADDRESS: Self = Self { bits: (1 << 10) | (1 << 16) };
  /// `Address`: `protocol = 1`, `system = 2`, `hostname = 3` (strings) and `port = 4` (varint).
  pub const ADDRESS: Self = Self { bits: (1 << 10) | (1 << 18) | (1 << 26) | (1 << 32) };

  /// The set with `key` added; keys of field numbers above 7 are not tracked.
  #[must_use]
  pub fn with(self, key: ProtoKey) -> Self {
    let raw = key.raw();
    if raw >= 64 {
      return self;
    }
    Self { bits: self.bits | (1_u64 << raw) }
  }

  /// Whether every key of `required` is in this set.
  #[must_use]
  pub const fn contains_all(self, required: Self) -> bool {
    self.bits & required.bits == required.bits
  }

  /// The set from raw bits; bit `n` stands for the key whose raw value is `n`.
  #[must_use]
  pub const fn from_bits(bits: u64) -> Self {
    Self { bits }
  }
}
