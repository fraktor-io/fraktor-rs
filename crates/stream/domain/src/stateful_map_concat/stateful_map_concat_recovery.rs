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

//! How `statefulMapConcat` goes on behind a failure of its accumulator.

use crate::supervision::SupervisionDirective;

/// What a supervised failure starts (`handleException`, `Ops.scala:2601-2615`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatefulMapConcatRecovery {
  /// Fail the stage.
  Fail,
  /// Ask the accumulator for its last elements, outside the supervision.
  Finish,
  /// Keep the accumulator and what is left of its iterator, and ask the upstream.
  Resume,
  /// Create a new accumulator, drop the iterator, and ask the upstream.
  Restart,
}

impl StatefulMapConcatRecovery {
  /// Resolves the directive of the decider. An upstream at its end leaves nothing to resume or to restart.
  #[must_use]
  pub const fn resolve(directive: SupervisionDirective, upstream_ended: bool) -> Self {
    match (directive, upstream_ended) {
      | (SupervisionDirective::Stop, _) => Self::Fail,
      | (SupervisionDirective::Resume | SupervisionDirective::Restart, true) => Self::Finish,
      | (SupervisionDirective::Resume, false) => Self::Resume,
      | (SupervisionDirective::Restart, false) => Self::Restart,
    }
  }
}
