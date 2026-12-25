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

//! Runs a [`Traversal`] and returns its islands (`PhasedFusingActorMaterializer.scala:486-596,739-827`).

use alloc::{vec, vec::Vec};
use core::mem;

use super::{
  mat_value_stack::MatValueStack, pending_islands::PendingIslands, phase_island::PhaseIsland,
  traversal_wiring::TraversalWiring, MatValue, Traversal, TraversalStep,
};
use crate::{
  async_time::SharedClock,
  kernel::{
    attributes::{Attributes, InputBufferAttribute},
    boundary::{IslandInputBoundary, IslandOutputBoundary},
    error::StreamError,
    interpreter::GraphInterpreter,
    stage::{CreateContext, MaterializationEnv, StageLogic},
  },
};

const DEFAULT_INPUT_BUFFER_MAX: u32 = 16;

/// The islands of a traversal, which are ready but do not run yet, and its materialized value.
pub(crate) struct MaterializedTraversal {
  /// The islands in the order in which the traversal enters them.
  pub(crate) islands: Vec<PhaseIsland>,
  /// Whether the first island is the default one. It is not when every module lies in an async island.
  pub(crate) has_default_island: bool,
  pub(crate) cross_island_wire_count: usize,
  pub(crate) value: MatValue,
}

struct Visit {
  attributes: Vec<Attributes>,
  /// The effective attributes of the default island and of each entered one.
  entered: Vec<Attributes>,
  logics: Vec<Vec<StageLogic>>,
  /// The input buffer of each atomic module.
  input_buffers: Vec<u32>,
  values: MatValueStack,
}

impl MaterializedTraversal {
  /// Visits `traversal` once: each atomic module gives its logic to the current island and its
  /// materialized value to the stack.
  ///
  /// Every module inherits the defaults of `env` and `attributes`. `root_attributes` belong to the
  /// default island alone.
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of the first factory or operation that fails, or of a traversal that is
  /// not balanced.
  pub(crate) fn run(
    traversal: &Traversal,
    attributes: &Attributes,
    root_attributes: &Attributes,
    env: &MaterializationEnv,
    clock: Option<&SharedClock>,
  ) -> Result<Self, StreamError> {
    let wiring = TraversalWiring::of(traversal)?;
    let pending = PendingIslands::new(wiring.islands.len(), env, clock);
    let defaults = env.defaults().map_or_else(Attributes::none, Clone::clone);
    let mut visit = Visit {
      attributes: vec![defaults.and(attributes)],
      entered: vec![defaults.and(root_attributes).and(attributes)],
      logics: wiring.islands.iter().map(|_| Vec::new()).collect(),
      input_buffers: Vec::with_capacity(wiring.atomics.len()),
      values: MatValueStack::default(),
    };
    let value = match visit.run(traversal, &wiring, &pending) {
      | Ok(value) => value,
      | Err(err) => {
        visit.abort_all(&err);
        return Err(err);
      },
    };
    let mut logics = mem::take(&mut visit.logics);
    connect_boundaries(&wiring, &visit.input_buffers, &mut logics);
    let islands = logics
      .into_iter()
      .zip(pending.into_timers())
      .enumerate()
      .map(|(island, (logics, timers))| PhaseIsland {
        interpreter: GraphInterpreter::new(logics, wiring.connections(island)),
        attributes: visit.entered[wiring.islands[island]].clone(),
        timers,
      })
      .collect();
    Ok(Self {
      islands,
      has_default_island: wiring.islands[0] == 0,
      cross_island_wire_count: wiring.cross_wires.len(),
      value,
    })
  }
}

impl Visit {
  fn run(
    &mut self,
    traversal: &Traversal,
    wiring: &TraversalWiring,
    pending: &PendingIslands,
  ) -> Result<MatValue, StreamError> {
    for step in traversal.steps() {
      self.step(step, wiring, pending)?;
    }
    if self.attributes.len() != 1 {
      return Err(StreamError::from_message("unbalanced attribute nesting in Traversal"));
    }
    mem::take(&mut self.values).finish()
  }

  /// Aborts every stage created so far through `GraphInterpreter::try_abort`, releasing owned
  /// registrations, actors, callbacks, and boundary-abort hooks without starting uninitialized
  /// stages.
  fn abort_all(&mut self, error: &StreamError) {
    for logics in mem::take(&mut self.logics) {
      if !logics.is_empty() {
        GraphInterpreter::new(logics, Vec::new()).try_abort(error.clone());
      }
    }
  }

  fn step(
    &mut self,
    step: &TraversalStep,
    wiring: &TraversalWiring,
    pending: &PendingIslands,
  ) -> Result<(), StreamError> {
    match step {
      | TraversalStep::MaterializeAtomic { factory, .. } => {
        let place = &wiring.atomics[self.input_buffers.len()];
        let effective = self.effective_attributes();
        let cx = CreateContext::new(effective, pending.env(place.island)).with_stage_id(place.stage_id);
        let (logic, value) = factory(place.in_connections.clone(), place.out_connections.clone(), &cx)?;
        if logic.in_connections() != place.in_connections || logic.out_connections() != place.out_connections {
          self.logics[place.island].push(logic);
          return Err(StreamError::from_message("the logic of an atomic module must keep its connections"));
        }
        let input_buffer =
          effective.get::<InputBufferAttribute>().map_or(DEFAULT_INPUT_BUFFER_MAX, InputBufferAttribute::max);
        self.input_buffers.push(input_buffer);
        self.logics[place.island].push(logic);
        self.values.push_atomic(value)
      },
      | TraversalStep::Pop => self.values.pop(),
      | TraversalStep::PushNotUsed => self.values.push_not_used(),
      | TraversalStep::Transform(transform) => self.values.transform(transform.as_ref()),
      | TraversalStep::Compose { combine, reverse } => self.values.compose(combine.as_ref(), *reverse),
      | TraversalStep::PushAttributes(attributes) => {
        self.attributes.push(self.effective_attributes().and(attributes));
        Ok(())
      },
      | TraversalStep::PopAttributes => {
        if self.attributes.len() == 1 {
          return Err(StreamError::from_message("attribute stack underflow on PopAttributes"));
        }
        drop(self.attributes.pop());
        Ok(())
      },
      | TraversalStep::EnterIsland(_) => {
        self.entered.push(self.effective_attributes().clone());
        Ok(())
      },
      | TraversalStep::ExitIsland => Ok(()),
    }
  }

  /// The top of the attribute stack, which `PopAttributes` never empties.
  fn effective_attributes(&self) -> &Attributes {
    &self.attributes[self.attributes.len() - 1]
  }
}

impl Drop for Visit {
  fn drop(&mut self) {
    if self.logics.iter().any(|logics| !logics.is_empty()) {
      self.abort_all(&StreamError::from_message("materialization aborted during unwind"));
    }
  }
}

/// Bridges each wire between two islands by an output and an input boundary (`createPublisher`,
/// `takePublisher`).
fn connect_boundaries(wiring: &TraversalWiring, input_buffers: &[u32], logics: &mut [Vec<StageLogic>]) {
  for wire in &wiring.cross_wires {
    let (output, output_logic, to_upstream) = IslandOutputBoundary::build(wire.out_connection);
    let (input, input_logic, to_downstream) =
      IslandInputBoundary::build(wire.in_connection, input_buffers[wire.to_atomic]);
    output.connect_downstream(to_downstream);
    input.connect_upstream(to_upstream);
    logics[wire.from_island].push(output_logic);
    logics[wire.to_island].push(input_logic);
  }
}
