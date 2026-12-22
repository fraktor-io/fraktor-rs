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

//! Downstream demand bookkeeping of `Balance` (`Graph.scala:1005-1078`).

/// Mirrors `Balance`'s `needDownstreamPulls` and `downstreamsRunning`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BalanceDemand {
  /// Outputs that still have to pull before the first dispatch (`waitForAllDownstreams`).
  pub need_downstream_pulls: u32,
  /// Outputs that have not cancelled.
  pub downstreams_running: u32,
}

impl BalanceDemand {
  /// Creates the state of a balance with `output_ports` outputs (`Graph.scala:1024-1025`).
  #[must_use]
  pub const fn new(output_ports: u32, wait_for_all_downstreams: bool) -> Self {
    let need_downstream_pulls = if wait_for_all_downstreams { output_ports } else { 0 };
    Self { need_downstream_pulls, downstreams_running: output_ports }
  }

  /// Records the first pull of an output (`Graph.scala:1050-1054`).
  #[must_use]
  pub const fn on_first_pull(self) -> Self {
    let need_downstream_pulls = if self.need_downstream_pulls > 0 { self.need_downstream_pulls - 1 } else { 0 };
    Self { need_downstream_pulls, downstreams_running: self.downstreams_running }
  }

  /// Returns `true` once every awaited output has pulled, so elements may be dispatched
  /// (`Graph.scala:1056`).
  #[must_use]
  pub const fn may_dispatch(self) -> bool {
    self.need_downstream_pulls == 0
  }

  /// Handles an output cancellation; `None` means the stage cancels (`Graph.scala:1068-1078`).
  ///
  /// `has_pulled` tells whether the cancelled output pulled at least once.
  #[must_use]
  pub const fn on_downstream_finish(self, eager_cancel: bool, has_pulled: bool) -> Option<Self> {
    if eager_cancel || self.downstreams_running <= 1 {
      None
    } else {
      let need_downstream_pulls = if !has_pulled && self.need_downstream_pulls > 0 {
        self.need_downstream_pulls - 1
      } else {
        self.need_downstream_pulls
      };
      Some(Self { need_downstream_pulls, downstreams_running: self.downstreams_running - 1 })
    }
  }
}
