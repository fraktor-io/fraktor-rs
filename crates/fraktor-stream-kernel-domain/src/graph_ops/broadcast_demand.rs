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

//! Downstream demand bookkeeping of `Broadcast` (`Graph.scala:678-748`).

/// Mirrors `Broadcast`'s `pendingCount` and `downstreamsRunning`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BroadcastDemand {
  /// Running outputs that have not pulled since the last push.
  pub pending_count: u32,
  /// Outputs that have not cancelled.
  pub downstreams_running: u32,
}

impl BroadcastDemand {
  /// Creates the state of a broadcast with `output_ports` outputs (`Graph.scala:680-682`).
  #[must_use]
  pub const fn new(output_ports: u32) -> Self {
    Self { pending_count: output_ports, downstreams_running: output_ports }
  }

  /// Resets pending pulls to the running outputs after a push (`Graph.scala:685`).
  #[must_use]
  pub const fn on_push(self) -> Self {
    Self { pending_count: self.downstreams_running, downstreams_running: self.downstreams_running }
  }

  /// Records a pull from a pending output (`Graph.scala:731-735`).
  #[must_use]
  pub const fn on_pull(self) -> Self {
    let pending_count = if self.pending_count > 0 { self.pending_count - 1 } else { 0 };
    Self { pending_count, downstreams_running: self.downstreams_running }
  }

  /// Returns `true` when upstream must be pulled: every running output pulled and upstream not
  /// pulled yet (`Graph.scala:715-716`).
  #[must_use]
  pub const fn should_pull_upstream(self, upstream_pulled: bool) -> bool {
    self.pending_count == 0 && !upstream_pulled
  }

  /// Handles an output cancellation; `None` means the stage cancels (`Graph.scala:737-748`).
  ///
  /// `eager` is the resolved eager-cancel flag of the cancelled output and `was_pending` tells
  /// whether that output had not pulled since the last push.
  #[must_use]
  pub const fn on_downstream_finish(self, eager: bool, was_pending: bool) -> Option<Self> {
    if eager || self.downstreams_running <= 1 {
      None
    } else {
      let pending_count =
        if was_pending && self.pending_count > 0 { self.pending_count - 1 } else { self.pending_count };
      Some(Self { pending_count, downstreams_running: self.downstreams_running - 1 })
    }
  }
}
