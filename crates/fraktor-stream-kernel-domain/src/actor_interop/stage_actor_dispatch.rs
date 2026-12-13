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

//! The `IDLE` / `SCHEDULED` / `STOPPED` election of the stage actor's lazy dispatch
//! (`GraphStage.scala:345-470`).

use super::TellOutcome;

/// The drain election state of a stage actor's message queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageActorDispatch {
  /// No drain is scheduled; the queue is empty.
  Idle,
  /// One drain is scheduled or running.
  Scheduled,
  /// The stage stopped: the queue is dropped and nothing is accepted again.
  Stopped,
}

impl StageActorDispatch {
  /// Decides a tell: dropped once the stage completed or the dispatch stopped, else queued, and
  /// the first tell after `Idle` schedules the drain.
  #[must_use]
  pub const fn tell_outcome(self, stage_completed: bool) -> TellOutcome {
    if stage_completed {
      TellOutcome::Dropped
    } else {
      match self {
        | Self::Stopped => TellOutcome::Dropped,
        | Self::Idle => TellOutcome::QueuedAndScheduleDrain,
        | Self::Scheduled => TellOutcome::Queued,
      }
    }
  }

  /// Returns the state after a tell with `outcome`.
  #[must_use]
  pub const fn after_tell(self, outcome: TellOutcome) -> Self {
    match outcome {
      | TellOutcome::QueuedAndScheduleDrain => Self::Scheduled,
      | TellOutcome::Queued | TellOutcome::Dropped => self,
    }
  }

  /// Returns the state when a drain batch ends: `Stopped` once the stage completed, `Idle` only
  /// when the recheck finds the queue empty, else `Scheduled` for another batch
  /// (`publishIdleOrSchedule`).
  #[must_use]
  pub const fn after_drain(self, queue_empty: bool, stage_completed: bool) -> Self {
    if stage_completed {
      Self::Stopped
    } else {
      match self {
        | Self::Stopped => Self::Stopped,
        | Self::Idle | Self::Scheduled => {
          if queue_empty {
            Self::Idle
          } else {
            Self::Scheduled
          }
        },
      }
    }
  }

  /// Returns `true` when queued messages must be dropped (`stopDispatch`).
  #[must_use]
  pub const fn is_stopped(self) -> bool {
    matches!(self, Self::Stopped)
  }
}
