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

//! Multi-island materialized graph owning one [`GraphInterpreter`] per async island
//! (`PhasedFusingActorMaterializer.scala:573-576,795-827`).

use alloc::vec::Vec;

use crate::kernel::{error::StreamError, interpreter::GraphInterpreter};

/// A materialized [`ClosedGraph`](super::ClosedGraph) split into independent
/// [`GraphInterpreter`] islands connected by asynchronous boundaries.
pub struct IslandGraph {
  islands: Vec<GraphInterpreter>,
  cross_island_edge_count: usize,
}

impl IslandGraph {
  pub(crate) const fn new(islands: Vec<GraphInterpreter>, cross_island_edge_count: usize) -> Self {
    Self { islands, cross_island_edge_count }
  }

  pub(crate) fn into_single(mut self) -> Option<GraphInterpreter> {
    self.islands.pop()
  }

  /// Returns the number of materialized islands.
  #[must_use]
  pub fn island_count(&self) -> usize {
    self.islands.len()
  }

  /// Returns the number of cross-island async boundary edges.
  #[must_use]
  pub const fn cross_island_edge_count(&self) -> usize {
    self.cross_island_edge_count
  }

  /// Initializes every island interpreter.
  pub fn init(&mut self) {
    self.islands.iter_mut().for_each(GraphInterpreter::init);
  }

  /// Initializes a single island interpreter, returning `false` if `index` is out of bounds.
  pub fn init_island(&mut self, index: usize) -> bool {
    self.islands.get_mut(index).map(|island| island.init()).is_some()
  }

  /// Drives a single island's pending async inputs and synchronous events.
  pub fn step_island(&mut self, index: usize, input_limit: usize, event_limit: usize) -> usize {
    self
      .islands
      .get_mut(index)
      .map_or(0, |island| island.run_async_inputs(input_limit, event_limit) + island.execute(event_limit))
  }

  /// Drives all islands round-robin until quiescent or `max_rounds` is reached.
  pub fn execute(&mut self, max_rounds: usize, event_limit: usize) -> usize {
    let mut total = 0;
    for _ in 0..max_rounds {
      let work: usize =
        self.islands.iter_mut().map(|i| i.run_async_inputs(event_limit, event_limit) + i.execute(event_limit)).sum();
      total += work;
      if work == 0 && self.islands.iter().all(|i| i.async_inputs().is_empty()) {
        break;
      }
    }
    total
  }

  /// Returns `true` when every island interpreter has completed or been finalized.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.islands.iter().all(|i| i.is_completed() || i.is_finished())
  }

  /// Finalizes every owned island interpreter, running `post_stop` at most once per stage.
  pub fn finish(&mut self) {
    self.islands.iter_mut().for_each(GraphInterpreter::finish);
  }

  /// Abruptly terminates every unfinished island interpreter with `error`.
  pub fn try_abort(&mut self, error: StreamError) {
    self.islands.iter_mut().for_each(|i| i.try_abort(error.clone()));
  }
}
