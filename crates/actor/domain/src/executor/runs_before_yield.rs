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

//! Pure rule by which a long-lived worker lets the other tasks of its thread go
//! first after a number of runs.

/// The runs that a worker has ended since it last yielded, and the number after
/// which it yields.
///
/// The count goes back to zero with each yield, so the k-th run of a worker is
/// followed by a yield exactly when the setting divides k. A setting of zero acts
/// as one: the worker yields after each run.
#[derive(Clone, Copy)]
pub struct RunsBeforeYield {
  runs: u32,
  runs_per_yield: u32,
}

impl RunsBeforeYield {
  /// A worker that has not run anything yet.
  #[must_use]
  pub const fn new(runs_per_yield: u32) -> Self {
    Self { runs: 0, runs_per_yield }
  }

  /// Counts a run that has ended, and decides whether the worker yields before it
  /// looks for the next one.
  #[must_use]
  pub const fn end_run(&mut self) -> bool {
    let runs = self.runs.saturating_add(1);
    if runs < self.runs_per_yield {
      self.runs = runs;
      return false;
    }
    self.runs = 0;
    true
  }
}
