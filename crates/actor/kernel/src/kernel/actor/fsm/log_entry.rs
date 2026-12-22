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

//! One entry of the rolling event log of a logging finite state machine.

use crate::kernel::message::Message;

/// One event a logging [`Fsm`](crate::kernel::actor::fsm::Fsm) recorded,
/// with the state and data it was in when the event arrived.
///
/// Mirrors `org.apache.pekko.actor.FSM.LogEntry(stateName, stateData, event)`,
/// which `LoggingFSM.getLog` hands out. The machine records the entry
/// before the state function sees the event, so the state and data are
/// the ones the event was handled in, not the ones it led to.
#[derive(Clone, Debug)]
pub struct FsmLogEntry<S, D> {
  state_name: S,
  state_data: D,
  event: Message,
}

impl<S, D> FsmLogEntry<S, D> {
  /// Creates the entry for `event`, received in `state_name` with
  /// `state_data`.
  pub const fn new(state_name: S, state_data: D, event: Message) -> Self {
    Self { state_name, state_data, event }
  }

  /// Returns the state the event was received in.
  ///
  /// Mirrors `LogEntry.stateName`.
  pub const fn state_name(&self) -> &S {
    &self.state_name
  }

  /// Returns the data the machine held when the event was received.
  ///
  /// Mirrors `LogEntry.stateData`.
  pub const fn state_data(&self) -> &D {
    &self.state_data
  }

  /// Returns the event as it was received.
  ///
  /// Mirrors `LogEntry.event`.
  pub const fn event(&self) -> &Message {
    &self.event
  }
}
