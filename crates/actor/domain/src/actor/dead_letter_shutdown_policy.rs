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

//! Pure rules for logging dead letters while an actor system shuts down.

#[cfg(test)]
#[path = "dead_letter_shutdown_policy_test.rs"]
mod tests;

/// Decides what `pekko.log-dead-letters-during-shutdown` does to the dead letter listener.
///
/// Mirrors `suppressedDuringShutdown` of Pekko's `DeadLetterListener`
/// (`DeadLetterListener.scala:174-197`) and the stop of the listener in
/// `ActorSystemImpl.finalTerminate` (`ActorSystem.scala:1146`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeadLetterShutdownPolicy;

impl DeadLetterShutdownPolicy {
  /// Returns whether a dead letter goes unlogged because the system shuts down.
  ///
  /// `run_terminates` says whether the coordinated shutdown that has started terminates the system,
  /// and is `None` while none has started. A run that leaves the system alive suppresses nothing.
  #[must_use]
  pub const fn suppresses(log_during_shutdown: bool, run_terminates: Option<bool>) -> bool {
    match run_terminates {
      | Some(terminates) => terminates && !log_during_shutdown,
      | None => false,
    }
  }

  /// Returns whether the listener stops before the user guardian when the system ends.
  #[must_use]
  pub const fn stops_listener_first(log_during_shutdown: bool) -> bool {
    !log_during_shutdown
  }
}
