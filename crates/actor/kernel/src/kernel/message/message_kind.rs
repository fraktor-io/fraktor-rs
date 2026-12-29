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

use core::any::TypeId;

use crate::kernel::actor::actor_selection::ActorSelectionMessage;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorControl;
use crate::kernel::actor::{
  death_watch::AddressTerminated,
  timer::{InfluenceReceiveTimeoutTimerMsg, NotInfluenceReceiveTimeoutTimerMsg},
  Identify, Kill, PoisonPill, Terminated,
};
use crate::kernel::message::{AutoReceivedKind, Message};

#[cfg(test)]
#[path = "message_kind_test.rs"]
mod tests;

/// What a message is to the cell that handles it.
///
/// Pekko's `ActorCell.invoke` asks once whether a message is an
/// `AutoReceivedMessage` (`ActorCell.scala:573`). Here a payload answers
/// through a virtual call, so the cell asks it once for its kind, and the
/// answer names the auto-received message as well. The kind follows from the
/// type of the payload alone, so the compiler works it out for each type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MessageKind {
  /// A message for the actor.
  Ordinary,
  /// A message that the cell handles itself (Pekko's `AutoReceivedMessage`).
  AutoReceived(AutoReceivedKind),
  /// The envelope of a timer, which the cell opens first.
  TimerTick,
  /// What a test asks of the cell. The actor never gets it.
  #[cfg(feature = "test-support")]
  ActorControl,
}

impl MessageKind {
  /// Returns the kind of `message`.
  pub(crate) fn of(message: &Message) -> Self {
    message.payload_kind()
  }

  /// Returns the kind of the messages that carry a `payload_type`.
  pub(super) fn of_type(payload_type: TypeId) -> Self {
    if payload_type == TypeId::of::<Terminated>() {
      return Self::AutoReceived(AutoReceivedKind::Terminated);
    }
    if payload_type == TypeId::of::<AddressTerminated>() {
      return Self::AutoReceived(AutoReceivedKind::AddressTerminated);
    }
    if payload_type == TypeId::of::<Kill>() {
      return Self::AutoReceived(AutoReceivedKind::Kill);
    }
    if payload_type == TypeId::of::<PoisonPill>() {
      return Self::AutoReceived(AutoReceivedKind::PoisonPill);
    }
    if payload_type == TypeId::of::<ActorSelectionMessage>() {
      return Self::AutoReceived(AutoReceivedKind::Selection);
    }
    if payload_type == TypeId::of::<Identify>() {
      return Self::AutoReceived(AutoReceivedKind::Identify);
    }
    if payload_type == TypeId::of::<InfluenceReceiveTimeoutTimerMsg>()
      || payload_type == TypeId::of::<NotInfluenceReceiveTimeoutTimerMsg>()
    {
      return Self::TimerTick;
    }
    #[cfg(feature = "test-support")]
    if payload_type == TypeId::of::<ActorControl>() {
      return Self::ActorControl;
    }
    Self::Ordinary
  }
}
