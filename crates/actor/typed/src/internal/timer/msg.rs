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

//! The message a typed timer sends to its own actor.

use core::any::TypeId;

use fraktor_actor_kernel::kernel::message::{Message, MessageEnvelope};

use crate::timer::TimerKey;

/// What a timer sends to its actor when it fires.
///
/// Mirrors `TimerSchedulerImpl.TimerMsg`: the actor hands the behavior the
/// timer's message only when `key` still names a timer of `generation` that
/// the timers of `owner` hold, so a message a cancelled or replaced timer left
/// in the mailbox is dropped. It influences the receive timeout as the timer's
/// message does, and has no other marker of it
/// (`TimerSchedulerImpl.scala:120-123`).
#[derive(Clone, Debug)]
pub(crate) struct TimerMsg {
  key: TimerKey,
  generation: u64,
  owner: usize,
  message_type: TypeId,
}

impl TimerMsg {
  /// The message of the timer `key` of `generation`, started by the timers of
  /// `owner`, which hands over a message of the type `message_type`.
  pub(crate) const fn new(key: TimerKey, generation: u64, owner: usize, message_type: TypeId) -> Self {
    Self { key, generation, owner, message_type }
  }

  /// Gives the kernel the message, with the receive timeout marker of the
  /// timer's own.
  pub(crate) fn into_message(self) -> Message {
    Message::from_envelope(self)
  }

  /// Returns the key of the timer.
  pub(crate) const fn key(&self) -> &TimerKey {
    &self.key
  }

  /// Returns the generation of the timer.
  pub(crate) const fn generation(&self) -> u64 {
    self.generation
  }

  /// Returns the timers that started the timer.
  pub(crate) const fn owner(&self) -> usize {
    self.owner
  }
}

impl MessageEnvelope for TimerMsg {
  type Message = Self;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<Self>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    self.message_type
  }
}
