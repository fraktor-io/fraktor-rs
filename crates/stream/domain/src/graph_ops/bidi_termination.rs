// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Terminal propagation between the two directions of a BidiFlow.

use crate::lifecycle::StageOutcome;

/// Whether the channels terminate independently or share their terminal outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BidiTermination {
  /// Each channel can finish while the other remains open (`BidiFlow.scala:23-47`).
  Independent,
  /// A terminal signal also terminates the opposite channel (`CoupledTerminationFlow.scala:21-51`).
  Coupled,
}

impl BidiTermination {
  /// Returns the terminal outcome for the opposite channel, if it must also close.
  ///
  /// A normal downstream cancellation has the outcome `Complete`.
  #[must_use]
  pub const fn opposite(self, outcome: StageOutcome) -> Option<StageOutcome> {
    match self {
      | Self::Independent => None,
      | Self::Coupled => Some(outcome),
    }
  }
}
