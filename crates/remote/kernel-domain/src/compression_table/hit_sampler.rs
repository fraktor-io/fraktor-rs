// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Adaptive throughput-based hit sampling for Artery compression (`Codecs.scala:396-400,491,580-595`).

/// Pure state and decision logic for adaptive compression hit sampling (`Codecs.scala:396-400,491,580-595`).
///
/// Tracks message counts across 1-second windows and chooses a power-of-two minus one mask:
/// - `rate < 1_000` msg/s: mask `0` (every message counted)
/// - `1_000 <= rate < 10_000` msg/s: mask `63` (every 64th message)
/// - `10_000 <= rate < 100_000` msg/s: mask `127` (every 128th message)
/// - `rate >= 100_000` msg/s: mask `255` (every 256th message)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HitSampler {
  message_count: u64,
  heavy_hitter_mask: u64,
  tick_timestamp_nanos: u64,
  tick_message_count: u64,
}

impl HitSampler {
  /// One second in nanoseconds (`TimeUnit.SECONDS.toNanos(1)`, `Codecs.scala:584`).
  pub const NANOS_PER_SECOND: u64 = 1_000_000_000;
  /// Rate threshold above which every 64th message is sampled (`Codecs.scala:398,586`).
  pub const RATE_THRESHOLD_64: u64 = 1_000;
  /// Rate threshold above which every 128th message is sampled (`Codecs.scala:587`).
  pub const RATE_THRESHOLD_128: u64 = 10_000;
  /// Rate threshold above which every 256th message is sampled (`Codecs.scala:588`).
  pub const RATE_THRESHOLD_256: u64 = 100_000;
  /// Mask for counting every message (`Codecs.scala:586`).
  pub const MASK_NONE: u64 = 0;
  /// Mask for counting every 64th message (`(1 << 6) - 1`, `Codecs.scala:587`).
  pub const MASK_64: u64 = 63;
  /// Mask for counting every 128th message (`(1 << 7) - 1`, `Codecs.scala:588`).
  pub const MASK_128: u64 = 127;
  /// Mask for counting every 256th message (`(1 << 8) - 1`, `Codecs.scala:589`).
  pub const MASK_256: u64 = 255;

  /// Creates a sampler anchored at `now_nanos` with no sampling active (`heavy_hitter_mask == 0`).
  #[must_use]
  pub const fn new(now_nanos: u64) -> Self {
    Self {
      message_count: 0,
      heavy_hitter_mask: Self::MASK_NONE,
      tick_timestamp_nanos: now_nanos,
      tick_message_count: 0,
    }
  }

  /// Total messages observed by this sampler.
  #[must_use]
  pub const fn message_count(&self) -> u64 {
    self.message_count
  }

  /// Current sampling bitmask (`0`, `63`, `127`, or `255`).
  #[must_use]
  pub const fn heavy_hitter_mask(&self) -> u64 {
    self.heavy_hitter_mask
  }

  /// Timestamp in nanoseconds of the last sampling window tick.
  #[must_use]
  pub const fn tick_timestamp_nanos(&self) -> u64 {
    self.tick_timestamp_nanos
  }

  /// Message count at the last sampling window tick.
  #[must_use]
  pub const fn tick_message_count(&self) -> u64 {
    self.tick_message_count
  }

  /// Selects the sampling bitmask for `rate_per_sec` (`Codecs.scala:586-589`).
  #[must_use]
  pub const fn mask_for_rate(rate_per_sec: u64) -> u64 {
    if rate_per_sec < Self::RATE_THRESHOLD_64 {
      Self::MASK_NONE
    } else if rate_per_sec < Self::RATE_THRESHOLD_128 {
      Self::MASK_64
    } else if rate_per_sec < Self::RATE_THRESHOLD_256 {
      Self::MASK_128
    } else {
      Self::MASK_256
    }
  }

  /// Computes messages per second from `delta_messages` over `elapsed_nanos`, clamping a zero
  /// elapsed duration to `1` ns (`math.max(1, now - tickTimestamp)`, `Codecs.scala:583-584`) and
  /// saturating at `u64::MAX`.
  #[must_use]
  pub const fn rate_per_second(delta_messages: u64, elapsed_nanos: u64) -> u64 {
    let elapsed = if elapsed_nanos == 0 { 1 } else { elapsed_nanos };
    let scaled = (delta_messages as u128) * (Self::NANOS_PER_SECOND as u128) / (elapsed as u128);
    if scaled > (u64::MAX as u128) {
      u64::MAX
    } else {
      scaled as u64
    }
  }

  /// Returns whether a message with `message_count` should record hits under `mask` when
  /// compression is `enabled` (`Codecs.scala:491`).
  #[must_use]
  pub const fn should_record(enabled: bool, message_count: u64, mask: u64) -> bool {
    enabled && (message_count & mask) == 0
  }

  /// Updates the sampling mask at `now_nanos` (`Codecs.scala:581-595`).
  #[must_use]
  pub const fn on_tick(&self, now_nanos: u64) -> Self {
    let elapsed = now_nanos.saturating_sub(self.tick_timestamp_nanos);
    let delta = self.message_count.saturating_sub(self.tick_message_count);
    let rate = Self::rate_per_second(delta, elapsed);
    let heavy_hitter_mask = Self::mask_for_rate(rate);
    Self {
      message_count: self.message_count,
      heavy_hitter_mask,
      tick_timestamp_nanos: now_nanos,
      tick_message_count: self.message_count,
    }
  }

  /// Records one incoming message at `now_nanos`, advancing the 1-second sampling window if at least
  /// [`Self::NANOS_PER_SECOND`] has elapsed since the previous tick, and returns `(next_state,
  /// should_record)` (`Codecs.scala:421,491,581-595`).
  #[must_use]
  pub const fn record_message(&self, now_nanos: u64, enabled: bool) -> (Self, bool) {
    let base = if now_nanos.saturating_sub(self.tick_timestamp_nanos) >= Self::NANOS_PER_SECOND {
      self.on_tick(now_nanos)
    } else {
      *self
    };
    let message_count = base.message_count.wrapping_add(1);
    let next = Self {
      message_count,
      heavy_hitter_mask: base.heavy_hitter_mask,
      tick_timestamp_nanos: base.tick_timestamp_nanos,
      tick_message_count: base.tick_message_count,
    };
    let record = Self::should_record(enabled, message_count, next.heavy_hitter_mask);
    (next, record)
  }
}
