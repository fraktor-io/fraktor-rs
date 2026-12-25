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
  timer::{InfluenceReceiveTimeoutTimerMsg, NotInfluenceReceiveTimeoutTimerMsg},
  Identify, Kill, PoisonPill, Terminated,
};
use crate::kernel::message::Message;

#[cfg(test)]
#[path = "message_kind_test.rs"]
mod tests;

/// What a message is to the cell that handles it.
///
/// Pekko's `ActorCell.invoke` asks once whether a message is an
/// `AutoReceivedMessage` (`ActorCell.scala:573`). Here a payload answers
/// through a virtual call, so the cell asks it once for its type and takes the
/// kind from the answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MessageKind {
  /// A message for the actor.
  Ordinary,
  /// A message that the cell handles itself (Pekko's `AutoReceivedMessage`).
  AutoReceived,
  /// The envelope of a timer, which the cell opens first.
  TimerTick,
  /// What a test asks of the cell. The actor never gets it.
  #[cfg(feature = "test-support")]
  ActorControl,
}

impl MessageKind {
  /// Returns the kind of `message`.
  pub(crate) fn of(message: &Message) -> Self {
    let payload_type = message.payload_type_id();
    if payload_type == TypeId::of::<PoisonPill>()
      || payload_type == TypeId::of::<Kill>()
      || payload_type == TypeId::of::<Identify>()
      || payload_type == TypeId::of::<Terminated>()
      || payload_type == TypeId::of::<ActorSelectionMessage>()
    {
      return Self::AutoReceived;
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
