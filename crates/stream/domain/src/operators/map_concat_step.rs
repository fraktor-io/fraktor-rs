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

//! What `mapConcat` does next (`MapConcat.scala:45-85`).

use crate::supervision::SupervisionOutcome;

/// The next step of the stage at its ports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MapConcatStep {
  /// Push the next element of the current iterator.
  PushNext,
  /// Pull the next element of upstream.
  Pull,
  /// Complete the stage.
  Complete,
  /// Fail the stage.
  Fail,
  /// Do nothing until the next event.
  Wait,
}

impl MapConcatStep {
  /// Answers a demand of downstream, which a new iterator meets as well (`MapConcat.scala:59-68`).
  #[must_use]
  pub const fn on_demand(has_next: bool, upstream_closed: bool) -> Self {
    if has_next {
      Self::PushNext
    } else if upstream_closed {
      Self::Complete
    } else {
      Self::Pull
    }
  }

  /// Decides behind a push, or when upstream finishes, whether anything is left to do for a closed
  /// upstream (`MapConcat.scala:63-65,82`).
  #[must_use]
  pub const fn behind_closed_upstream(has_next: bool) -> Self {
    if has_next {
      Self::Wait
    } else {
      Self::Complete
    }
  }

  /// Decides about a failure of the function or of its iterator (`MapConcat.scala:70-78`).
  #[must_use]
  pub const fn after_failure(outcome: SupervisionOutcome, upstream_closed: bool, already_pulled: bool) -> Self {
    match outcome {
      | SupervisionOutcome::FailStage => Self::Fail,
      | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
        if upstream_closed {
          Self::Complete
        } else if already_pulled {
          Self::Wait
        } else {
          Self::Pull
        }
      },
    }
  }
}
