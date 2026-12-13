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

//! 32-bit MurmurHash matching `org.apache.pekko.routing.MurmurHash`.

const VISIBLE_MAGIC: i32 = 0x971E_137B_u32 as i32;
const HIDDEN_MAGIC_A: i32 = 0x9554_3787_u32 as i32;
const HIDDEN_MAGIC_B: i32 = 0x2AD7_EB25_u32 as i32;
const VISIBLE_MIXER: i32 = 0x52DC_E729_u32 as i32;
const HIDDEN_MIXER_A: i32 = 0x7B7D_159C_u32 as i32;
const HIDDEN_MIXER_B: i32 = 0x6BCE_6396_u32 as i32;
const FINAL_MIXER_1: i32 = 0x85EB_CA6B_u32 as i32;
const FINAL_MIXER_2: i32 = 0xC2B2_AE35_u32 as i32;

const SEED_STRING: i32 = 0xF7CA_7FD2_u32 as i32;
const SEED_ARRAY: i32 = 0x3C07_4A61_u32 as i32;

/// Non-cryptographic 32-bit hash matching `org.apache.pekko.routing.MurmurHash`
/// (`routing/MurmurHash.scala`).
pub struct MurmurHash;

impl MurmurHash {
  /// Begins a new hash with `seed`.
  #[must_use]
  pub const fn start_hash(seed: i32) -> i32 {
    seed ^ VISIBLE_MAGIC
  }

  /// Returns the initial magic integer in stream A.
  #[must_use]
  pub const fn start_magic_a() -> i32 {
    HIDDEN_MAGIC_A
  }

  /// Returns the initial magic integer in stream B.
  #[must_use]
  pub const fn start_magic_b() -> i32 {
    HIDDEN_MAGIC_B
  }

  /// Incorporates `value` into `hash` using stream values `magic_a` and `magic_b`.
  #[must_use]
  pub const fn extend_hash(hash: i32, value: i32, magic_a: i32, magic_b: i32) -> i32 {
    let rotated = value.wrapping_mul(magic_a).rotate_left(11);
    (hash ^ rotated.wrapping_mul(magic_b)).wrapping_mul(3).wrapping_add(VISIBLE_MIXER)
  }

  /// Advances magic stream A.
  #[must_use]
  pub const fn next_magic_a(magic_a: i32) -> i32 {
    magic_a.wrapping_mul(5).wrapping_add(HIDDEN_MIXER_A)
  }

  /// Advances magic stream B.
  #[must_use]
  pub const fn next_magic_b(magic_b: i32) -> i32 {
    magic_b.wrapping_mul(5).wrapping_add(HIDDEN_MIXER_B)
  }

  /// Performs final mixing on `hash`.
  #[must_use]
  pub const fn finalize_hash(hash: i32) -> i32 {
    let mut i = hash ^ ((hash as u32) >> 16) as i32;
    i = i.wrapping_mul(FINAL_MIXER_1);
    i ^= ((i as u32) >> 13) as i32;
    i = i.wrapping_mul(FINAL_MIXER_2);
    i ^ ((i as u32) >> 16) as i32
  }

  /// Computes the hash of a virtual node `(node_hash, vnode)` as
  /// `ConsistentHash.concatenateNodeHash` does (`ConsistentHash.scala:217-222`).
  #[must_use]
  pub const fn concatenate_node_hash(node_hash: i32, vnode: i32) -> i32 {
    let h = Self::start_hash(node_hash);
    let h = Self::extend_hash(h, vnode, HIDDEN_MAGIC_A, HIDDEN_MAGIC_B);
    Self::finalize_hash(h)
  }

  /// Computes `MurmurHash.arrayHash` for an `Array[Byte]`.
  ///
  /// JVM bytes are signed (`i8`), so each byte's `##` is sign-extended to `i32`.
  #[must_use]
  pub fn array_hash(bytes: &[u8]) -> i32 {
    let mut h = Self::start_hash((bytes.len() as i32).wrapping_mul(SEED_ARRAY));
    let mut c = HIDDEN_MAGIC_A;
    let mut k = HIDDEN_MAGIC_B;
    for &byte in bytes {
      h = Self::extend_hash(h, i32::from(byte as i8), c, k);
      c = Self::next_magic_a(c);
      k = Self::next_magic_b(k);
    }
    Self::finalize_hash(h)
  }

  /// Computes `MurmurHash.stringHash` over UTF-16 code units, matching
  /// `s.charAt(j)` and `s.length` on the JVM.
  #[must_use]
  pub fn string_hash(value: &str) -> i32 {
    let utf16_len = value.encode_utf16().count() as i32;
    let mut h = Self::start_hash(utf16_len.wrapping_mul(SEED_STRING));
    let mut c = HIDDEN_MAGIC_A;
    let mut k = HIDDEN_MAGIC_B;
    let mut units = value.encode_utf16();
    while let Some(first) = units.next() {
      if let Some(second) = units.next() {
        let pair = ((i32::from(first)) << 16).wrapping_add(i32::from(second));
        h = Self::extend_hash(h, pair, c, k);
        c = Self::next_magic_a(c);
        k = Self::next_magic_b(k);
      } else {
        h = Self::extend_hash(h, i32::from(first), c, k);
      }
    }
    Self::finalize_hash(h)
  }
}
