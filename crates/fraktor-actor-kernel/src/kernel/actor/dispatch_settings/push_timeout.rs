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

//! The push time-out policy of a bounded mailbox.

use core::time::Duration;

use fraktor_actor_kernel_domain::dispatch::PushTimeout as DomainPushTimeout;

/// How long a sender waits when enqueueing into a full bounded mailbox.
///
/// Mirrors `mailbox-push-timeout-time` in Pekko's `reference.conf:689-694` and
/// `BoundedQueueBasedMessageQueue.enqueue` (`dispatch/Mailbox.scala:581-595`):
///
/// - Zero (`Immediate`) refuses immediately and routes the envelope to dead
///   letters without waiting (used by `bounded-capacity:N`,
///   `dispatch/Mailboxes.scala:221-225`).
/// - A positive duration (`Finite`) waits up to that duration for room, then
///   routes the envelope to dead letters if still full (`10s` by default).
/// - A negative duration (`Infinite`) waits until room opens or the mailbox
///   closes (`queue.put(handle)`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PushTimeout {
  /// Never wait when full; route to dead letters immediately.
  Immediate,
  /// Wait up to this positive duration for room before routing to dead letters.
  Finite(Duration),
  /// Wait indefinitely until room opens or the mailbox closes.
  Infinite,
}

impl PushTimeout {
  /// The default `mailbox-push-timeout-time` of Pekko's `reference.conf:694` (10 seconds).
  pub const DEFAULT: Self = Self::from_domain(DomainPushTimeout::DEFAULT);

  /// Immediate refusal with no wait (`Duration.Zero`).
  pub const ZERO: Self = Self::from_domain(DomainPushTimeout::ZERO);

  /// Unbounded wait until room opens or the mailbox closes (negative duration).
  pub const INFINITE: Self = Self::from_domain(DomainPushTimeout::INFINITE);

  /// Converts a non-negative [`Duration`] into a [`PushTimeout`]: zero becomes
  /// [`Self::Immediate`], and any positive duration becomes [`Self::Finite`].
  #[must_use]
  pub const fn from_duration(duration: Duration) -> Self {
    Self::from_domain(DomainPushTimeout::from_duration(duration))
  }

  /// Interprets a signed nanosecond count as Pekko's `mailbox-push-timeout-time`:
  /// negative is [`Self::Infinite`], zero is [`Self::Immediate`], and positive
  /// is [`Self::Finite`].
  #[must_use]
  pub const fn from_signed_nanos(nanos: i64) -> Self {
    Self::from_domain(DomainPushTimeout::from_signed_nanos(nanos))
  }

  /// Resolves the effective push time-out for a bounded mailbox section.
  ///
  /// A `bounded-capacity:N` name always resolves to [`Self::Immediate`]
  /// (`Mailboxes.scala:221-225`). Otherwise an explicit section setting wins,
  /// falling back to `default-mailbox` and finally [`Self::DEFAULT`] (`10s`).
  #[must_use]
  pub const fn resolve(explicit: Option<Self>, default_mailbox: Option<Self>, is_bounded_capacity_id: bool) -> Self {
    let explicit = Self::option_to_domain(explicit);
    let default_mailbox = Self::option_to_domain(default_mailbox);
    Self::from_domain(DomainPushTimeout::resolve(explicit, default_mailbox, is_bounded_capacity_id))
  }

  /// Returns `true` when this policy never waits on a full queue.
  #[must_use]
  pub const fn is_immediate(self) -> bool {
    self.to_domain().is_immediate()
  }

  const fn to_domain(self) -> DomainPushTimeout {
    match self {
      | Self::Immediate => DomainPushTimeout::Immediate,
      | Self::Finite(duration) => DomainPushTimeout::Finite(duration),
      | Self::Infinite => DomainPushTimeout::Infinite,
    }
  }

  const fn from_domain(timeout: DomainPushTimeout) -> Self {
    match timeout {
      | DomainPushTimeout::Immediate => Self::Immediate,
      | DomainPushTimeout::Finite(duration) => Self::Finite(duration),
      | DomainPushTimeout::Infinite => Self::Infinite,
    }
  }

  const fn option_to_domain(timeout: Option<Self>) -> Option<DomainPushTimeout> {
    match timeout {
      | Some(timeout) => Some(timeout.to_domain()),
      | None => None,
    }
  }
}

impl Default for PushTimeout {
  fn default() -> Self {
    Self::DEFAULT
  }
}
