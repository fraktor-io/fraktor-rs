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

//! Builder of the operators between the two ends of an [`AsyncTimeProbe`](super::AsyncTimeProbe).

use fraktor_stream_kernel::{
  async_time::StageTimerRegistry,
  kernel::{interpreter::Connection, stage::StageLogic},
};

/// Wires timed operators into a linear chain: stage `0` is the upstream probe, and each
/// added operator reads the previous connection and writes a new one.
pub struct AsyncTimeChain {
  registry: StageTimerRegistry,
  stages: Vec<StageLogic>,
  connections: Vec<Connection>,
}

impl AsyncTimeChain {
  pub(crate) fn new(registry: StageTimerRegistry, upstream: StageLogic) -> Self {
    Self { registry, stages: vec![upstream], connections: Vec::new() }
  }

  /// Returns the timer registry the operators install their timers in.
  #[must_use]
  pub const fn registry(&self) -> &StageTimerRegistry {
    &self.registry
  }

  /// Returns the stage id the next added operator gets.
  #[must_use]
  pub fn next_stage_id(&self) -> usize {
    self.stages.len()
  }

  /// Returns the connection the next added operator reads from.
  #[must_use]
  pub fn current_conn(&self) -> usize {
    self.connections.len()
  }

  /// Adds the operator `build(stage_id, in_conn, out_conn, registry)`.
  #[must_use]
  pub fn via(mut self, build: impl FnOnce(usize, usize, usize, &StageTimerRegistry) -> StageLogic) -> Self {
    let stage_id = self.stages.len();
    let in_conn = self.connections.len();
    self.connections.push(Connection::new(Some((stage_id - 1, 0)), Some((stage_id, 0))));
    let logic = build(stage_id, in_conn, in_conn + 1, &self.registry);
    self.stages.push(logic);
    self
  }

  pub(crate) fn finish(
    mut self,
    downstream: impl FnOnce(usize, usize) -> StageLogic,
  ) -> (Vec<StageLogic>, Vec<Connection>, StageTimerRegistry) {
    let stage_id = self.stages.len();
    let in_conn = self.connections.len();
    self.connections.push(Connection::new(Some((stage_id - 1, 0)), Some((stage_id, 0))));
    self.stages.push(downstream(stage_id, in_conn));
    (self.stages, self.connections, self.registry)
  }
}
