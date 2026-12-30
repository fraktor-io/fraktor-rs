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

//! Signals that `ZipWithN` waits for before a row can leave (`Graph.scala:1301-1356`).

use super::ZipFollowUp;
use crate::supervision::SupervisionOutcome;

/// Mirrors the `pending` counter and the `willShutDown` flag of `ZipWithN`.
///
/// A pull adds the number of inputs to the counter and each element takes one, so the counter reaches zero
/// exactly when every input holds an element and downstream has asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZipDemand {
  input_ports: i64,
  pending: i64,
  will_shut_down: bool,
}

impl ZipDemand {
  /// Creates the state of a stage with `input_ports` inputs (`Graph.scala:1301-1303`).
  #[must_use]
  pub const fn new(input_ports: u32) -> Self {
    Self { input_ports: input_ports as i64, pending: 0, will_shut_down: false }
  }

  /// Records that an input has got an element (`Graph.scala:1342`).
  #[must_use]
  pub const fn on_push(self) -> Self {
    Self { input_ports: self.input_ports, pending: self.pending - 1, will_shut_down: self.will_shut_down }
  }

  /// Records that downstream has asked (`Graph.scala:1354`).
  #[must_use]
  pub const fn on_pull(self) -> Self {
    Self {
      input_ports: self.input_ports,
      pending: self.pending + self.input_ports,
      will_shut_down: self.will_shut_down,
    }
  }

  /// Returns `true` when a push or a pull lets a row leave (`Graph.scala:1343,1355`).
  #[must_use]
  pub const fn is_row_due(self) -> bool {
    self.pending == 0
  }

  /// Records that an input has completed. `None` means that the stage completes at once, because no element
  /// of that input waits (`Graph.scala:1346-1349`).
  #[must_use]
  pub const fn on_upstream_finish(self, holds_element: bool) -> Option<Self> {
    if holds_element {
      Some(Self { input_ports: self.input_ports, pending: self.pending, will_shut_down: true })
    } else {
      None
    }
  }

  /// Returns what follows a row that has left (`Graph.scala:1327-1328`).
  #[must_use]
  pub const fn after_row(self) -> ZipFollowUp {
    if self.will_shut_down {
      ZipFollowUp::CompleteStage
    } else {
      ZipFollowUp::PullAll
    }
  }

  /// Returns what follows a row for which the zipper failed. A row that is dropped leaves the demand of
  /// downstream open, so the counter waits for the next row (`Graph.scala:1314-1324`).
  #[must_use]
  pub const fn after_failure(self, outcome: SupervisionOutcome) -> (Self, ZipFollowUp) {
    match outcome {
      | SupervisionOutcome::FailStage => (self, ZipFollowUp::FailStage),
      | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
        if self.will_shut_down {
          (self, ZipFollowUp::CompleteStage)
        } else {
          (self.on_pull(), ZipFollowUp::PullAll)
        }
      },
    }
  }
}
