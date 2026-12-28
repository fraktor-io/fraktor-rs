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

//! Pure supervision outcome resolution (`Supervision.scala:20-99`).

use super::SupervisionDirective;

/// Stage-level action derived from a [`SupervisionDirective`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisionOutcome {
  /// Drop the failing element and pull the next element (`Supervision.Resume`).
  DropAndPull,
  /// Reset operator state, drop the failing element, and pull (`Supervision.Restart`).
  ResetAndPull,
  /// Fail the stage (`Supervision.Stop`).
  FailStage,
}

impl SupervisionOutcome {
  /// Maps a [`SupervisionDirective`] to its deterministic [`SupervisionOutcome`].
  #[must_use]
  pub const fn resolve(directive: SupervisionDirective) -> Self {
    match directive {
      | SupervisionDirective::Resume => Self::DropAndPull,
      | SupervisionDirective::Restart => Self::ResetAndPull,
      | SupervisionDirective::Stop => Self::FailStage,
    }
  }
}
