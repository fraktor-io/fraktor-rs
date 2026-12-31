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

//! Pure classification of a panic that the interpreter caught (`GraphInterpreter.scala:454-485`).

use super::{StagePanicMoment, StagePanicVerdict};

/// Decides what the interpreter does about a panic in the code of a stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StagePanicDecision {
  verdict: StagePanicVerdict,
}

impl StagePanicDecision {
  /// Classifies a panic at `moment`.
  ///
  /// `active_stage_present` says that the interpreter names a stage, and `stage_code_runs` that the panic comes from
  /// the code of that stage. The name outlives the code: the stage keeps it until the next event
  /// (`GraphInterpreter.scala:650`), while only the event itself is inside the `try` (`:509-512`). Whatever panics
  /// after it goes on to the caller (`:513-515`).
  ///
  /// `silent_stop_allowed` says that the running callback calls a supervised function of the user
  /// whose decider always stops, which Pekko turns into `failStage` without a log
  /// (`Ops.scala:73-81`). Only a port event asks for it.
  #[must_use]
  pub const fn classify(
    moment: StagePanicMoment,
    active_stage_present: bool,
    stage_code_runs: bool,
    silent_stop_allowed: bool,
  ) -> Self {
    let verdict = if !active_stage_present || !stage_code_runs {
      StagePanicVerdict::ReThrow
    } else {
      match moment {
        | StagePanicMoment::PreStart | StagePanicMoment::PostStop => StagePanicVerdict::LogAndFail,
        | StagePanicMoment::AsyncCallback => StagePanicVerdict::FailSilently,
        | StagePanicMoment::PortEvent => {
          if silent_stop_allowed {
            StagePanicVerdict::FailSilently
          } else {
            StagePanicVerdict::LogAndFail
          }
        },
      }
    };
    Self { verdict }
  }

  /// Returns what the interpreter does.
  #[must_use]
  pub const fn verdict(self) -> StagePanicVerdict {
    self.verdict
  }
}
