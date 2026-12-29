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

const NANOS_PER_MILLI: u64 = 1_000_000;

/// Bits per second for each token per millisecond.
const RATE_PER_TOKEN: u128 = 8_000;

/// The tokens that a throttled direction has left, one for each octet
/// (`ThrottlerTransportAdapter.scala:123-152`).
///
/// Pekko has the rate as a `Double` in tokens per second. Here it is a whole number of bits per second,
/// of which 8 are a token, so that no result is rounded twice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TokenBucket {
  pub(in crate::testconductor) capacity: u32,
  pub(in crate::testconductor) bits_per_second: u64,
  pub(in crate::testconductor) last_send_nanos: u64,
  /// Below 0 after a payload above the capacity.
  pub(in crate::testconductor) available: i32,
}

impl TokenBucket {
  /// `Player.scala:269-273`.
  pub(in crate::testconductor) const fn with_rate(bits_per_second: u64) -> Self {
    Self { capacity: 1000, bits_per_second, last_send_nanos: 0, available: 0 }
  }

  /// The tokens since the last payload, at most `i32::MAX` as `Double.toInt` has it
  /// (`ThrottlerTransportAdapter.scala:147-148`).
  const fn generated(self, now_nanos: u64) -> u32 {
    let millis = now_nanos.saturating_sub(self.last_send_nanos) / NANOS_PER_MILLI;
    let tokens = (millis as u128) * (self.bits_per_second as u128) / RATE_PER_TOKEN;
    if tokens > 2_147_483_647 {
      2_147_483_647
    } else {
      tokens as u32
    }
  }

  /// A payload above the capacity goes on when any token is left (`ThrottlerTransportAdapter.scala:127-130`).
  pub(in crate::testconductor) const fn is_available(self, now_nanos: u64, tokens: u32) -> bool {
    if tokens > self.capacity {
      self.available > 0
    } else {
      self.available as i64 + self.generated(now_nanos) as i64 >= tokens as i64
    }
  }

  /// `ThrottlerTransportAdapter.scala:135-137`.
  pub(in crate::testconductor) const fn consume(self, now_nanos: u64, tokens: u32) -> Self {
    let left = self.available as i64 - tokens as i64 + self.generated(now_nanos) as i64;
    let available = if left > self.capacity as i64 { self.capacity as i64 } else { left };
    Self { last_send_nanos: now_nanos, available: Self::narrow(available), ..self }
  }

  const fn narrow(tokens: i64) -> i32 {
    if tokens > 2_147_483_647 {
      2_147_483_647
    } else if tokens < -2_147_483_648 {
      -2_147_483_648
    } else {
      tokens as i32
    }
  }

  /// The tokens that are left do not count (`ThrottlerTransportAdapter.scala:142-145`).
  pub(in crate::testconductor) const fn nanos_to_available(self, now_nanos: u64, tokens: u32) -> u64 {
    let wanted = if tokens > self.capacity { 1 } else { tokens };
    let needed = wanted.saturating_sub(self.generated(now_nanos));
    if needed == 0 {
      return 0;
    }
    if self.bits_per_second == 0 {
      return u64::MAX;
    }
    let nanos = (needed as u128) * 8_000_000_000 / (self.bits_per_second as u128);
    if nanos > 18_446_744_073_709_551_615 {
      u64::MAX
    } else {
      nanos as u64
    }
  }
}
