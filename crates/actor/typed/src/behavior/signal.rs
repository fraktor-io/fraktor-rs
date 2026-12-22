// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The signals a behavior receives.

use crate::{
  behavior::{ChildFailed, MessageAdaptionFailure, Terminated},
  internal::supervision::SupervisorSignal,
};

/// A notification about the life of the actor or of the actors it watches.
///
/// Mirrors `org.apache.pekko.actor.typed.Signal` and its subclasses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Signal {
  /// Sent to the behavior before the actor restarts. Mirrors `PreRestart`.
  PreRestart,
  /// Sent to the behavior after the actor stopped. Mirrors `PostStop`.
  PostStop,
  /// A watched actor stopped. Mirrors `Terminated`.
  Terminated(Terminated),
  /// A child actor stopped because it failed. Mirrors `ChildFailed`.
  ChildFailed(ChildFailed),
  /// A message adapter failed to adapt a message, or the actor was sent a
  /// message of another type. Mirrors `MessageAdaptionFailure`.
  MessageAdaptionFailure(MessageAdaptionFailure),
  /// A timer signal of a restarting supervisor that no supervisor around the
  /// behavior owns any longer, such as the `ResetRestartCount` of a nested
  /// supervisor that a restart of an outer one replaced.
  ///
  /// Mirrors `RestartSupervisor.ScheduledRestart` and
  /// `RestartSupervisor.ResetRestartCount`, which are signals: a supervisor
  /// that does not own one passes it on (`Supervision.scala:240-253`), and it
  /// reaches the behavior, which usually leaves it unhandled.
  Supervisor(SupervisorSignal),
  /// A signal poison pill used with
  /// [`PoisonPillInterceptor`](crate::behavior::poison_pill::PoisonPillInterceptor).
  ///
  /// Mirrors `org.apache.pekko.actor.typed.internal.PoisonPill`.
  PoisonPill,
}

impl Signal {
  /// Returns the termination this signal reports.
  ///
  /// Pekko's `ChildFailed` is a `Terminated`, so `Terminated(ref)` matches it
  /// too; this answers for both variants.
  pub fn terminated(&self) -> Option<&Terminated> {
    match self {
      | Self::Terminated(terminated) => Some(terminated),
      | Self::ChildFailed(child_failed) => Some(child_failed.terminated()),
      | Self::PreRestart
      | Self::PostStop
      | Self::MessageAdaptionFailure(_)
      | Self::Supervisor(_)
      | Self::PoisonPill => None,
    }
  }
}
