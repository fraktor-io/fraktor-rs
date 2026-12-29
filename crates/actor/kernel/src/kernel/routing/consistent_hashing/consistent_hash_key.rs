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

//! Key data hashed by [`ConsistentHashingRoutingLogic`](super::ConsistentHashingRoutingLogic).

use alloc::{string::String, vec::Vec};

use crate::kernel::routing::MurmurHash;

/// The data to be hashed for consistent-hashing routee selection.
///
/// Mirrors the `Array[Byte]` and `String` fast paths of
/// `ConsistentHashingRoutingLogic.select` (`ConsistentHashing.scala:234-236`);
/// arbitrary values can be encoded to `Bytes` or `String` by the caller or
/// hash mapping.
///
/// An integer becomes the bytes that Pekko's `IntSerializer` and `LongSerializer`
/// write, low byte first (`PrimitiveSerializers.scala:42-52, 80-90`), so that it
/// goes to the same routee as there.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ConsistentHashKey {
  /// Raw byte array hashed via `MurmurHash::array_hash`.
  Bytes(Vec<u8>),
  /// UTF-8 string hashed via `MurmurHash::string_hash` (over UTF-16 code units).
  String(String),
}

impl ConsistentHashKey {
  /// Computes the 32-bit Pekko MurmurHash of this key.
  #[must_use]
  pub fn hash_value(&self) -> i32 {
    match self {
      | Self::Bytes(bytes) => MurmurHash::array_hash(bytes),
      | Self::String(text) => MurmurHash::string_hash(text),
    }
  }
}

impl From<String> for ConsistentHashKey {
  fn from(value: String) -> Self {
    Self::String(value)
  }
}

impl From<&str> for ConsistentHashKey {
  fn from(value: &str) -> Self {
    Self::String(String::from(value))
  }
}

impl From<Vec<u8>> for ConsistentHashKey {
  fn from(value: Vec<u8>) -> Self {
    Self::Bytes(value)
  }
}

impl From<&[u8]> for ConsistentHashKey {
  fn from(value: &[u8]) -> Self {
    Self::Bytes(value.to_vec())
  }
}

impl From<i32> for ConsistentHashKey {
  fn from(value: i32) -> Self {
    Self::Bytes(value.to_le_bytes().to_vec())
  }
}

impl From<i64> for ConsistentHashKey {
  fn from(value: i64) -> Self {
    Self::Bytes(value.to_le_bytes().to_vec())
  }
}

impl From<u32> for ConsistentHashKey {
  fn from(value: u32) -> Self {
    Self::Bytes(value.to_le_bytes().to_vec())
  }
}

impl From<u64> for ConsistentHashKey {
  fn from(value: u64) -> Self {
    Self::Bytes(value.to_le_bytes().to_vec())
  }
}
