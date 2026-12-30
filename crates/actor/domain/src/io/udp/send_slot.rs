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

//! The place for the one datagram that a socket has not sent yet.

use core::fmt;

use super::{SendAttempt, SendOffer};

#[cfg(test)]
#[path = "send_slot_test.rs"]
mod tests;

/// The place for the one datagram that a socket has not sent yet.
///
/// Mirrors `pendingSend` and `retriedSend` of `WithUdpSend`, and `pendingSend` of `UdpConnection`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SendSlot {
  /// No datagram waits.
  Free,
  /// A datagram waits for its first try.
  Held,
  /// A datagram waits for its second try.
  Retried,
}

impl SendSlot {
  /// Decides about a datagram that is offered. A taken slot refuses an empty one too.
  pub const fn offer(&mut self, is_empty: bool) -> SendOffer {
    match self {
      | Self::Free => {
        if is_empty {
          SendOffer::Acknowledge
        } else {
          *self = Self::Held;
          SendOffer::Take
        }
      },
      | Self::Held | Self::Retried => SendOffer::Refuse,
    }
  }

  /// Decides about the datagram that waits after the host was asked to take it. `None` when no datagram
  /// waits.
  ///
  /// `is_sent` says whether the host took it. A socket without a peer has one retry, and a connected one,
  /// which sends only when the host has said that there is room, has none.
  pub const fn attempted(&mut self, is_sent: bool, has_retry: bool) -> Option<SendAttempt> {
    match self {
      | Self::Free => None,
      | Self::Held if !is_sent && has_retry => {
        *self = Self::Retried;
        Some(SendAttempt::TryLater)
      },
      | Self::Held | Self::Retried => {
        *self = Self::Free;
        Some(if is_sent { SendAttempt::Done } else { SendAttempt::Fail })
      },
    }
  }

  /// Gives the datagram that waits up.
  pub const fn clear(&mut self) {
    *self = Self::Free;
  }
}

impl fmt::Debug for SendSlot {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Free => f.write_str("Free"),
      | Self::Held => f.write_str("Held"),
      | Self::Retried => f.write_str("Retried"),
    }
  }
}
