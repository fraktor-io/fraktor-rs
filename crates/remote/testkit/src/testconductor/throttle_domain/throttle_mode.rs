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

use super::{Consumption, TokenBucket};

/// How a node treats payloads (`ThrottlerTransportAdapter.scala:118-175`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThrottleMode {
  /// All payloads go on.
  Unthrottled,
  /// All payloads are lost.
  Blackhole,
  /// Payloads wait for tokens.
  TokenBucket(TokenBucket),
}

impl ThrottleMode {
  /// Returns the mode for a rate in bits per second: a negative rate lets everything pass, and the
  /// rate 0 lets nothing pass (`Player.scala:263-273`).
  #[must_use]
  pub const fn from_bits_per_second(rate: i64) -> Self {
    if rate < 0 {
      Self::Unthrottled
    } else if rate == 0 {
      Self::Blackhole
    } else {
      Self::TokenBucket(TokenBucket::with_rate(rate as u64))
    }
  }

  /// Asks for `tokens`, one for each octet (`ThrottlerTransportAdapter.scala:132-140,156,168`).
  pub(in crate::testconductor) const fn try_consume(self, now_nanos: u64, tokens: u32) -> Consumption {
    match self {
      | Self::Unthrottled => Consumption { next: self, admitted: true },
      | Self::Blackhole => Consumption { next: self, admitted: false },
      | Self::TokenBucket(bucket) => {
        if bucket.is_available(now_nanos, tokens) {
          Consumption { next: Self::TokenBucket(bucket.consume(now_nanos, tokens)), admitted: true }
        } else {
          Consumption { next: self, admitted: false }
        }
      },
    }
  }

  /// Returns how long a payload that waits is held back
  /// (`ThrottlerTransportAdapter.scala:142-145,157,169`).
  pub(in crate::testconductor) const fn nanos_to_available(self, now_nanos: u64, tokens: u32) -> u64 {
    match self {
      | Self::Unthrottled | Self::Blackhole => 0,
      | Self::TokenBucket(bucket) => bucket.nanos_to_available(now_nanos, tokens),
    }
  }
}
