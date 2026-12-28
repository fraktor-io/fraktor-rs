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

//! The phases of one outbound lane's handshake (`Handshake.scala:47-50,81-219`).

use super::{CallbackAction, InputDisposition};

/// Where the outbound handshake of a lane stands. The timers a phase keeps armed follow from
/// the phase, so a completed or stopped lane cannot keep its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakePhase {
  /// Before the first pull; the handshake deadline is armed (`preStart`).
  Start,
  /// `ReqInProgress`: a `HandshakeReq` went out and the lane waits for the peer's UID.
  Waiting,
  /// The peer's UID is known; user messages flow.
  Completed,
  /// The deadline fired before completion (`HandshakeTimeoutException`).
  TimedOut,
  /// The lane stopped (`postStop`).
  Stopped,
}

impl HandshakePhase {
  /// Whether the `HandshakeTimeout` timer is armed.
  #[must_use]
  pub const fn deadline_armed(self) -> bool {
    matches!(self, Self::Start | Self::Waiting)
  }

  /// Whether the `HandshakeRetryTick` timer is armed.
  #[must_use]
  pub const fn retry_armed(self) -> bool {
    matches!(self, Self::Waiting)
  }

  /// Whether the lane still runs.
  #[must_use]
  pub const fn is_running(self) -> bool {
    !matches!(self, Self::TimedOut | Self::Stopped)
  }

  /// Whether user messages may pass (`onPush` requires `Completed`).
  #[must_use]
  pub const fn passes_user_messages(self) -> bool {
    matches!(self, Self::Completed)
  }

  /// A deadline delivered inside the completion callback stays pending if it preceded the first
  /// pull.
  #[must_use]
  pub const fn callback_deadline(self, demand: bool, deferred_deadline: bool) -> bool {
    deferred_deadline || (self.deadline_armed() && !demand)
  }

  /// Work at callback return, in the order in which the deadline and first pull arrived.
  #[must_use]
  pub const fn callback_action(self, demand: bool, deferred_deadline: bool) -> CallbackAction {
    if deferred_deadline {
      CallbackAction::TimeOut
    } else if matches!(self, Self::Start) && demand {
      CallbackAction::FirstPull
    } else {
      CallbackAction::Continue
    }
  }

  /// How the lane handles one user message when a probe or injected request can consume its demand.
  #[must_use]
  pub const fn input_disposition(
    self,
    in_callback: bool,
    demand: bool,
    input_after_probe: bool,
    inject: bool,
  ) -> Option<InputDisposition> {
    if in_callback || !self.passes_user_messages() || !(demand || input_after_probe) {
      None
    } else if demand && !inject {
      Some(InputDisposition::Deliver)
    } else {
      Some(InputDisposition::Retain)
    }
  }

  /// The first pull (`onPull` in `Start`): a known peer completes at once, otherwise the lane
  /// waits for the reply. Either way the lane sends a `HandshakeReq` first.
  #[must_use]
  pub const fn on_first_pull(self, peer_known: bool) -> Option<Self> {
    match self {
      | Self::Start => Some(if peer_known { Self::Completed } else { Self::Waiting }),
      | _ => None,
    }
  }

  /// The peer's UID became known (`uniqueRemoteAddressAsyncCallback`); only a waiting lane has
  /// registered its listener.
  #[must_use]
  pub const fn on_peer_known(self) -> Self {
    match self {
      | Self::Waiting => Self::Completed,
      | other => other,
    }
  }

  /// The `HandshakeTimeout` timer fired; `None` when it is not armed.
  #[must_use]
  pub const fn on_deadline(self) -> Option<Self> {
    if self.deadline_armed() {
      Some(Self::TimedOut)
    } else {
      None
    }
  }

  /// The lane is cancelled or shut down; `None` when it already ended.
  #[must_use]
  pub const fn on_stop(self) -> Option<Self> {
    if self.is_running() {
      Some(Self::Stopped)
    } else {
      None
    }
  }
}
