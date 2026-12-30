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

//! What the `filter` stage does at each of its events (`Ops.scala:105-139`).

/// The reaction of the `filter` stage to one event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterStep {
  /// Does nothing.
  Wait,
  /// Asks for the next element.
  Pull,
  /// Emits the element that passed and asks for the next one.
  EmitAndPull,
  /// Emits the element that passed and completes.
  EmitAndComplete,
  /// Completes.
  Complete,
}

impl FilterStep {
  /// Reacts to an element for which the predicate answered `passes` (`Ops.scala:110-117`).
  ///
  /// `Wait` holds an element that passed until the downstream asks for it.
  #[must_use]
  pub const fn on_push(passes: bool, demand: bool) -> Self {
    match (passes, demand) {
      | (false, _) => Self::Pull,
      | (true, true) => Self::EmitAndPull,
      | (true, false) => Self::Wait,
    }
  }

  /// Reacts to a demand of the downstream (`Ops.scala:126-135`).
  #[must_use]
  pub const fn on_pull(holds: bool, upstream_finished: bool) -> Self {
    match (holds, upstream_finished) {
      | (false, _) => Self::Wait,
      | (true, false) => Self::EmitAndPull,
      | (true, true) => Self::EmitAndComplete,
    }
  }

  /// Reacts to the completion of the upstream (`Ops.scala:137-139`).
  #[must_use]
  pub const fn on_upstream_finish(holds: bool) -> Self {
    if holds {
      Self::Wait
    } else {
      Self::Complete
    }
  }
}
