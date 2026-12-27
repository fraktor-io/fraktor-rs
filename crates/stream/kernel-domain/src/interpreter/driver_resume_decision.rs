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

//! Pure `resume_pending` decision for `ActorGraphInterpreter::drive_active_shells`
//! (`ActorGraphInterpreter.scala:1012-1025`, `actor_graph_interpreter_driver.qnt`).

/// Result of evaluating whether `ActorGraphInterpreter` must arm `resume_pending`
/// at the end of a `drive_active_shells` turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DriverResumeDecision {
  resume_pending: bool,
}

impl DriverResumeDecision {
  /// Computes the next `resume_pending` state from the driver's stop flag, remaining
  /// turn budget, pending shell work, and prior `resume_pending` state.
  ///
  /// - A stopped actor clears `resume_pending` (`stoppedClearsDriverState`).
  /// - A running actor whose budget hit zero with pending work arms `resume_pending`
  ///   (`deliverAsyncWake`, `noLostAsyncWake`).
  /// - Otherwise, the previous `resume_pending` state is preserved.
  #[must_use]
  pub const fn evaluate(
    actor_stopped: bool,
    current_limit: u32,
    has_pending_work: bool,
    was_resume_pending: bool,
  ) -> Self {
    let resume_pending = if actor_stopped {
      false
    } else if current_limit == 0 && has_pending_work {
      true
    } else {
      was_resume_pending
    };
    Self { resume_pending }
  }

  /// Returns whether a `Resume` message must remain pending after this turn.
  #[must_use]
  pub const fn is_resume_pending(self) -> bool {
    self.resume_pending
  }

  /// Returns whether the actor must take the queued `ResumeShell` of a shell out of the
  /// short-circuit buffer before it runs the shell (`ActorGraphInterpreter.scala:804-808,847-862`).
  ///
  /// A shell has at most one there, and only while `resume_scheduled` holds. The event that the
  /// actor popped from the buffer to run this shell is no longer in it. Without a limit the shell
  /// does not run, so its event keeps its place.
  #[must_use]
  pub const fn must_remove_queued_resume(
    has_limit: bool,
    resume_scheduled: bool,
    popped_own_short_circuit_resume: bool,
  ) -> bool {
    has_limit && resume_scheduled && !popped_own_short_circuit_resume
  }
}
