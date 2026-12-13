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

//! Pure cancellation strategy resolution (`GraphStage.scala:932-955`).

use super::{CancelCauseKind, StageOutcome};

/// Effective strategy kind (after unwrapping any `AfterDelay` wrapper).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancellationStrategyKind {
  /// Always complete the stage (`Attributes.CancellationStrategy.CompleteStage`).
  CompleteStage,
  /// Always fail the stage (`Attributes.CancellationStrategy.FailStage`).
  FailStage,
  /// Complete on normal cancel causes, fail on failure causes (`PropagateFailure`).
  PropagateFailure,
}

impl CancellationStrategyKind {
  /// Resolves the stage termination outcome for `cause` (`GraphStage.scala:936-951`).
  #[must_use]
  pub const fn resolve(self, cause: CancelCauseKind) -> StageOutcome {
    match self {
      | Self::CompleteStage => StageOutcome::Complete,
      | Self::FailStage => StageOutcome::Fail,
      | Self::PropagateFailure => match cause {
        | CancelCauseKind::NoMoreElementsNeeded | CancelCauseKind::StageWasCompleted => StageOutcome::Complete,
        | CancelCauseKind::Failure => StageOutcome::Fail,
      },
    }
  }
}
