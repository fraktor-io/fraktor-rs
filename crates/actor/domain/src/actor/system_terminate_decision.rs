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

//! Pure decisions for the `actor-system-terminate` phase of coordinated shutdown, and for whether the
//! end of an actor system runs that shutdown.

#[cfg(test)]
#[path = "system_terminate_decision_test.rs"]
mod tests;

/// Action chosen for the `actor-system-terminate` phase of coordinated shutdown.
///
/// Mirrors the branch matrix in Pekko's
/// `CoordinatedShutdown.initPhaseActorSystemTerminate`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:244-274`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SystemTerminateDecision {
  /// Neither terminate the actor system nor exit the process.
  DoNothing,
  /// Exit the process immediately without terminating the actor system.
  ExitImmediately,
  /// Terminate the actor system without exiting the process.
  TerminateOnly,
  /// Terminate the actor system and exit the process once termination finishes
  /// or its phase timeout elapses.
  TerminateAndExit,
}

impl SystemTerminateDecision {
  /// Decides what the `actor-system-terminate` phase should do from the
  /// resolved settings for the shutdown reason and whether a process shutdown
  /// hook is currently running. As in the original, a running hook only
  /// holds back the exit that follows termination; with termination off the
  /// process exits at once (`CoordinatedShutdown.scala:265-273`).
  ///
  /// Mirrors `decideSystemTerminate` in
  /// `crates/actor/kernel/specs/interface/coordinated_shutdown_system_contract.qnt`.
  #[must_use]
  pub const fn decide(terminate_actor_system: bool, exit_process: bool, running_shutdown_hook: bool) -> Self {
    if terminate_actor_system {
      if Self::should_exit_now(exit_process, running_shutdown_hook) {
        Self::TerminateAndExit
      } else {
        Self::TerminateOnly
      }
    } else if exit_process {
      Self::ExitImmediately
    } else {
      Self::DoNothing
    }
  }

  /// Returns whether process exit may proceed now, re-checking the
  /// shutdown-hook flag after waiting for termination or a phase timeout.
  ///
  /// Mirrors `shouldExitNow` in
  /// `crates/actor/kernel/specs/interface/coordinated_shutdown_system_contract.qnt`.
  #[must_use]
  pub const fn should_exit_now(exit_process: bool, running_shutdown_hook: bool) -> bool {
    exit_process && !running_shutdown_hook
  }

  /// Returns whether the end of an actor system goes over its coordinated shutdown, from
  /// `run-by-actor-system-terminate` and whether the system aborts (`ActorSystem.scala:1122`).
  ///
  /// Mirrors `runsShutdown` in
  /// `crates/actor/kernel/specs/interface/actor_system_abort_contract.qnt`.
  #[must_use]
  pub const fn runs_shutdown(run_by_terminate: bool, aborting: bool) -> bool {
    run_by_terminate && !aborting
  }
}
