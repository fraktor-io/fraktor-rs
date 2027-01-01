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

//! The class of a failure whose type name is not recorded.

use super::CausePayload;
use crate::supervision::SupervisionFailureKind;

#[cfg(test)]
#[path = "cause_class_test.rs"]
mod tests;

/// The exception of Pekko that a failure without a recorded type name stands for.
#[derive(Clone, Copy)]
pub enum CauseClass {
  /// `ActorInitializationException` (`actor/Actor.scala:198-199`).
  ActorInitialization,
  /// `PostRestartException` (`actor/Actor.scala:247-251`).
  PostRestart,
  /// `ActorKilledException` (`actor/Actor.scala:177`).
  ActorKilled,
  /// `DeathPactException` (`actor/Actor.scala:282-284`).
  DeathPact,
  /// `AskTimeoutException` (`pattern/AskSupport.scala:39`).
  AskTimeout,
}

impl CauseClass {
  /// Returns the class of a failure of `kind` whose value is `payload`, or
  /// `None` when neither tells it, as for every class of an application.
  ///
  /// A kind that Pekko raises as one exception decides first; the value decides
  /// for a failure that the actor raised itself.
  pub const fn of_failure(kind: SupervisionFailureKind, payload: CausePayload) -> Option<Self> {
    match kind {
      | SupervisionFailureKind::Initialization => Some(Self::ActorInitialization),
      | SupervisionFailureKind::PostRestart => Some(Self::PostRestart),
      | SupervisionFailureKind::Killed => Some(Self::ActorKilled),
      | SupervisionFailureKind::DeathPact => Some(Self::DeathPact),
      | SupervisionFailureKind::MessageHandling | SupervisionFailureKind::NonException => match payload {
        | CausePayload::ActorKilled => Some(Self::ActorKilled),
        | CausePayload::DeathPact => Some(Self::DeathPact),
        | CausePayload::AskTimeout => Some(Self::AskTimeout),
        | CausePayload::ApplicationNoStackTrace | CausePayload::Other => None,
      },
    }
  }

  /// Returns the name of the class in Pekko, without its package.
  pub const fn name(self) -> &'static str {
    match self {
      | Self::ActorInitialization => "ActorInitializationException",
      | Self::PostRestart => "PostRestartException",
      | Self::ActorKilled => "ActorKilledException",
      | Self::DeathPact => "DeathPactException",
      | Self::AskTimeout => "AskTimeoutException",
    }
  }

  /// Returns whether the class is a `NoStackTrace` in Pekko.
  pub const fn is_no_stack_trace(self) -> bool {
    match self {
      | Self::ActorKilled | Self::DeathPact | Self::AskTimeout => true,
      | Self::ActorInitialization | Self::PostRestart => false,
    }
  }

  /// Every class, each once.
  pub const ALL: [Self; 5] =
    [Self::ActorInitialization, Self::PostRestart, Self::ActorKilled, Self::DeathPact, Self::AskTimeout];
}
