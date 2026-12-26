// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a consumer controller does with a sequenced message arriving while a
//! delivery is in flight.

/// Decision for one sequenced message arriving while waiting for confirmation
/// (`ConsumerControllerImpl.scala:607-627`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryStash {
  /// Duplicate message from the same producer whose sequence is below
  /// `held_seq + stash_len + 1`.
  Duplicate,
  /// Stash reached `window_size`; message is dropped and will be recovered by
  /// resend.
  DropFull,
  /// Message fits in the stash and is queued behind the delivery in flight.
  Stash,
}

impl DeliveryStash {
  /// Decides whether an arriving sequenced message is a duplicate, dropped
  /// because the stash reached `window_size`, or stashed.
  #[must_use]
  pub const fn decide(held_seq: u64, stash_len: u32, window_size: u32, seq: u64, same_producer: bool) -> Self {
    let expected = held_seq.saturating_add(stash_len as u64).saturating_add(1);
    if same_producer && seq < expected {
      Self::Duplicate
    } else if stash_len >= window_size {
      Self::DropFull
    } else {
      Self::Stash
    }
  }

  /// Whether a controller that was told to stop has nothing left to deliver:
  /// its stash is empty and the last received message is confirmed
  /// (`ConsumerControllerImpl.scala:594, 703`).
  #[must_use]
  pub const fn is_drained(stash_len: u32, received: u64, confirmed: u64) -> bool {
    stash_len == 0 && received == confirmed
  }
}
