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

//! Pure decision for settling system termination across parallel runs (#1224, #2179).

use super::TerminationSettleInput;

/// Action chosen when deciding whether to advance or finish system termination.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TerminationSettleDecision {
  /// Do nothing; active runs, callbacks, or an active terminator prevent settling.
  Idle,
  /// Drive the requested fatal shutdown.
  DriveFatalShutdown,
  /// Finish the system and begin draining termination callbacks.
  FinishSystem,
  /// Advance the normal end stages.
  AdvanceEnd,
}

impl TerminationSettleDecision {
  /// Decides the next termination settle action from the current lifecycle snapshot.
  ///
  /// Mirrors `decideTerminationSettle` in
  /// `crates/actor/bundle/specs/interface/parallel_executor_lifecycle_contract.qnt`.
  #[must_use]
  pub const fn decide(input: TerminationSettleInput) -> Self {
    if input.active_runs > 0 || input.driving_callbacks {
      Self::Idle
    } else if input.fatal_shutdown_requested {
      if input.is_terminating {
        Self::Idle
      } else {
        Self::DriveFatalShutdown
      }
    } else if input.finish_ready {
      Self::FinishSystem
    } else if input.is_terminating {
      Self::Idle
    } else if input.end_requested || (input.reserved && input.manual_empty) {
      Self::AdvanceEnd
    } else {
      Self::Idle
    }
  }
}
