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

/// Decision for one sequenced message while no delivery is in flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryArrival {
  /// The first message of another producer. The consumer switches to that
  /// producer, opens a new window and delivers the message.
  Associate,
  /// The next message of the associated producer, which is delivered.
  Next,
  /// A message that must not reach the consumer.
  Discard,
}

impl DeliveryArrival {
  /// Decides from the highest delivered sequence `received`, the message's
  /// sequence and `first` mark, whether the `associated` producer sent it, and
  /// whether the consumer is `registering` to another producer.
  ///
  /// Only a first message switches producers. While registering, the messages
  /// of the associated producer are discarded, even the next one.
  #[must_use]
  pub const fn decide(received: u64, seq: u64, first: bool, associated: bool, registering: bool) -> Self {
    if !associated {
      if first {
        Self::Associate
      } else {
        Self::Discard
      }
    } else if registering {
      Self::Discard
    } else if seq > received && seq - received == 1 {
      Self::Next
    } else {
      Self::Discard
    }
  }
}
