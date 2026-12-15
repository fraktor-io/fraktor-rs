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

//! Stable 64-bit system UID generation and resolution
//! (`ArteryTransport.scala:414-427,1131-1143`, `AddressUidExtension.scala:46-50`).

/// Stable 64-bit incarnation identifier of an actor system.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SystemUid(u64);

impl SystemUid {
  /// Wraps an explicit raw 64-bit UID value.
  #[must_use]
  pub const fn from_raw(uid: u64) -> Self {
    Self(uid)
  }

  /// Generates a system UID from bind hostname, port, and timestamps (`ArteryTransport.generateSystemUid`).
  #[must_use]
  pub fn generate(hostname: &str, port: u16, timestamp1: u64, now_millis: u64, now_nanos: u64) -> Self {
    let fold = |parts: [i32; 3]| parts.into_iter().fold(23_i32, |acc, p| acc.wrapping_mul(31).wrapping_add(p));
    let hash1 = fold([str_hash(hostname), long_hash(timestamp1), long_hash(now_millis)]);
    let hash2 = fold([i32::from(port), long_hash(now_nanos), long_hash(now_millis)]);
    Self(((hash1 as u32 as u64) << 32) | u64::from(hash2 as u32))
  }

  /// Resolves the system UID, honoring `test_only_uid` (`pekko.test-only-uid`) when defined.
  #[must_use]
  pub fn resolve(
    test_only_uid: Option<u64>,
    hostname: &str,
    port: u16,
    timestamp1: u64,
    now_millis: u64,
    now_nanos: u64,
  ) -> Self {
    test_only_uid.map_or_else(|| Self::generate(hostname, port, timestamp1, now_millis, now_nanos), Self)
  }

  /// Generates a stable UID for a local-only system without remoting transport binding.
  #[must_use]
  pub fn local(timestamp1: u64, now_millis: u64, now_nanos: u64) -> Self {
    Self::generate("local", 0, timestamp1, now_millis, now_nanos)
  }

  /// Returns the underlying 64-bit UID value.
  #[must_use]
  pub const fn value(self) -> u64 {
    self.0
  }

  /// Returns `AddressUidExtension.longAddressUid` (64-bit for Artery, sign-extended 32-bit for classic).
  #[must_use]
  pub const fn long_address_uid(self, artery_enabled: bool) -> u64 {
    if artery_enabled {
      self.0
    } else {
      (self.0 as i32 as i64) as u64
    }
  }
}

const fn long_hash(value: u64) -> i32 {
  (value ^ (value >> 32)) as i32
}

fn str_hash(text: &str) -> i32 {
  text.encode_utf16().fold(0_i32, |hash, unit| hash.wrapping_mul(31).wrapping_add(i32::from(unit)))
}
