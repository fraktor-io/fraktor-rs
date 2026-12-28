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

//! What a consumer controller does with a sequenced message that arrived.

/// Decision for one sequenced message while no delivery is in flight
/// (`ConsumerControllerImpl.scala:297-340, 381-418, 440-469`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryArrival {
  /// The first message of another producer (or before any association). The
  /// consumer switches to that producer, opens a new window, and delivers the
  /// message.
  Associate,
  /// A non-first message arrived while `received == 0`. The consumer requests a
  /// full resend from sequence 0, clears its stash, and enters `resending`
  /// (`ConsumerControllerImpl.scala:396-408`).
  ResendAll,
  /// The next expected message (`received + 1`) of the associated producer,
  /// which is delivered.
  Next,
  /// A sequence gap (`seq > received + 1`) from the associated producer while
  /// active. The consumer requests a resend from `received + 1`, clears its
  /// stash, and enters `resending` (`ConsumerControllerImpl.scala:312-332`).
  Gap,
  /// A `first` message from the associated producer that is not the next
  /// expected sequence (and not an active gap). The consumer retries its
  /// `Request` (`ConsumerControllerImpl.scala:333-339, 461-462`).
  RetryRequest,
  /// A message that must not reach the consumer and triggers no control
  /// message.
  Discard,
}

impl DeliveryArrival {
  /// Decides from the highest delivered sequence `received`, the message's
  /// sequence and `first` mark, whether the `associated` producer sent it,
  /// whether the consumer is `registering` to another producer, and whether the
  /// consumer is currently `resending`.
  #[must_use]
  pub const fn decide(
    received: u64,
    seq: u64,
    first: bool,
    associated: bool,
    registering: bool,
    resending: bool,
  ) -> Self {
    if !associated || received == 0 {
      if first {
        Self::Associate
      } else if received == 0 {
        Self::ResendAll
      } else {
        Self::Discard
      }
    } else if registering {
      Self::Discard
    } else if seq > received && seq - received == 1 {
      Self::Next
    } else if !resending && seq > received && seq - received > 1 {
      Self::Gap
    } else if first {
      Self::RetryRequest
    } else {
      Self::Discard
    }
  }

  /// Decides for a consumer that uses flow control and never asks for a resend
  /// (`only-flow-control`). Any message of another producer associates, and a
  /// message after a gap is delivered as the next one
  /// (`ConsumerControllerImpl.scala:310-345, 376`).
  #[must_use]
  pub const fn decide_without_resend(
    received: u64,
    seq: u64,
    first: bool,
    associated: bool,
    registering: bool,
  ) -> Self {
    if !associated || received == 0 {
      Self::Associate
    } else if registering {
      Self::Discard
    } else if seq > received {
      Self::Next
    } else if first {
      Self::RetryRequest
    } else {
      Self::Discard
    }
  }
}
