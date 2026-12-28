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

//! Upstream completion bookkeeping of `Merge` and `MergePrioritized` (`Graph.scala:100-188,343-435`).

/// Mirrors `runningUpstreams` with the `eagerComplete` flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FanInUpstreams {
  /// Inputs that have not completed.
  pub running: u32,
  /// Complete as soon as one input completes.
  pub eager_complete: bool,
}

impl FanInUpstreams {
  /// Creates the state of a fan-in stage with `input_ports` inputs.
  #[must_use]
  pub const fn new(input_ports: u32, eager_complete: bool) -> Self {
    Self { running: input_ports, eager_complete }
  }

  /// Records an input completion (`Graph.scala:162-175`).
  #[must_use]
  pub const fn on_upstream_finish(self) -> Self {
    let running = if self.eager_complete || self.running == 0 { 0 } else { self.running - 1 };
    Self { running, eager_complete: self.eager_complete }
  }

  /// Returns `true` when every input has completed (`upstreamsClosed`).
  #[must_use]
  pub const fn upstreams_closed(self) -> bool {
    self.running == 0
  }

  /// Returns `true` when the stage completes: all inputs closed and nothing pending
  /// (`Graph.scala:131-138,171-174`).
  #[must_use]
  pub const fn should_complete(self, has_pending: bool) -> bool {
    self.running == 0 && !has_pending
  }
}
