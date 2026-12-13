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

//! Downstream cancellation bookkeeping of `Partition` (`Graph.scala:862-969`).

/// Mirrors `Partition`'s `downstreamRunning`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDownstreams {
  /// Outputs that have not cancelled.
  pub running: u32,
}

impl PartitionDownstreams {
  /// Creates the state of a partition with `output_ports` outputs (`Graph.scala:865`).
  #[must_use]
  pub const fn new(output_ports: u32) -> Self {
    Self { running: output_ports }
  }

  /// Handles an output cancellation; `None` means the stage cancels (`Graph.scala:951-966`).
  #[must_use]
  pub const fn on_downstream_finish(self, eager_cancel: bool) -> Option<Self> {
    if eager_cancel || self.running <= 1 {
      None
    } else {
      Some(Self { running: self.running - 1 })
    }
  }
}
