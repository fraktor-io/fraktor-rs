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

//! Traversal builder, materialized-value stack VM, and island slot tracking (#1888).
//!
//! Immutable completed `Traversal` plan (`TraversalBuilder.scala:51-146`).

use alloc::{vec, vec::Vec};

use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::error::StreamError;

mod atomic_wiring;
mod boundary_wire;
mod island_tag;
mod island_tracking;
mod keep;
mod mat_value;
mod mat_value_stack;
mod materialized_traversal;
mod not_used;
mod pending_islands;
mod pending_subscriptions;
mod phase_island;
mod sink_module;
mod source_module;
mod traversal_builder;
mod traversal_builder_error;
mod traversal_step;
mod traversal_wiring;
mod wire_end;

pub use island_tag::IslandTag;
pub use island_tracking::IslandTracking;
pub use keep::Keep;
pub use mat_value::MatValue;
pub(crate) use materialized_traversal::MaterializedTraversal;
pub use not_used::NotUsed;
pub(crate) use pending_subscriptions::TrackSubscription;
pub(crate) use phase_island::PhaseIsland;
pub use sink_module::SinkModule;
pub use source_module::SourceModule;
pub use traversal_builder::TraversalBuilder;
pub use traversal_builder_error::TraversalBuilderError;
pub use traversal_step::TraversalStep;
pub(crate) use traversal_wiring::TraversalWiring;

/// Immutable sequence of traversal instructions produced by a completed [`TraversalBuilder`].
#[derive(Debug, Clone)]
pub struct Traversal {
  steps: Vec<TraversalStep>,
  wires: Vec<(usize, usize)>,
  linear_default_offset: isize,
  rewired_first_to: bool,
}

impl Traversal {
  /// Constructs a `Traversal` from its validated steps and wire list.
  #[must_use]
  pub(crate) fn new(
    steps: Vec<TraversalStep>,
    wires: Vec<(usize, usize)>,
    linear_default_offset: isize,
    rewired_first_to: bool,
  ) -> Self {
    Self { steps, wires, linear_default_offset, rewired_first_to }
  }

  /// Returns an empty traversal pushing `NotUsed`.
  #[must_use]
  pub fn empty() -> Self {
    Self {
      steps: vec![TraversalStep::PushNotUsed],
      wires: Vec::new(),
      linear_default_offset: -1,
      rewired_first_to: false,
    }
  }

  /// Returns this traversal with `transform` applied to its materialized value.
  pub(crate) fn with_transform(
    mut self,
    transform: impl Fn(MatValue) -> Result<MatValue, StreamError> + Send + Sync + 'static,
  ) -> Self {
    self.steps.push(TraversalStep::transform(transform));
    self
  }

  /// Returns the traversal instructions in execution order.
  #[must_use]
  pub fn steps(&self) -> &[TraversalStep] {
    &self.steps
  }

  /// Returns the names of the ports of the atomic module with the number `atomic`, inlets first, or nothing
  /// if they have none.
  pub(crate) fn port_names(&self, atomic: usize) -> &[PortName] {
    let mut modules = self.steps.iter().filter_map(|step| match step {
      | TraversalStep::MaterializeAtomic { port_names, .. } => Some(&**port_names),
      | TraversalStep::MaterializeSource(_) | TraversalStep::MaterializeSink(_) => Some(&[] as &[PortName]),
      | _ => None,
    });
    modules.nth(atomic).unwrap_or(&[])
  }

  /// Returns the recorded `(out_slot, in_slot)` connections.
  #[must_use]
  pub fn wires(&self) -> &[(usize, usize)] {
    &self.wires
  }

  /// Returns the linear relative wiring offset (`-1` unless rewired for an embedded composite).
  #[must_use]
  pub const fn linear_default_offset(&self) -> isize {
    self.linear_default_offset
  }

  /// Returns whether the first `MaterializeAtomic` was rewired for a composite input offset.
  #[must_use]
  pub const fn is_rewired_first_to(&self) -> bool {
    self.rewired_first_to
  }
}
