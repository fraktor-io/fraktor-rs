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

//! Linear and composite traversal builder (`TraversalBuilder.scala:458-1425`).

use alloc::{boxed::Box, vec::Vec};

use fraktor_stream_domain::{graph_ops::PortName, traversal::KeepKind};

use super::{MatValue, SinkModule, SourceModule, Traversal, TraversalBuilderError, TraversalStep};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  stage::{CreateContext, StageLogic},
  sync::Arc,
};

type AtomicFactoryFn =
  dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError> + Send + Sync;
type ComposeMatFn = dyn Fn(MatValue, MatValue) -> Result<MatValue, StreamError> + Send + Sync;

/// Builder that wires stream module ports and generates a [`Traversal`] VM program.
#[derive(Debug, Clone)]
pub struct TraversalBuilder {
  steps: Vec<TraversalStep>,
  wires: Vec<(usize, usize)>,
  unwired_outs: usize,
  is_complete: bool,
  linear_default_offset: isize,
  rewired_first_to: bool,
  next_island_id: u32,
  in_slots: usize,
  out_slots: usize,
}

impl TraversalBuilder {
  /// Creates an empty builder with `unwired_outs` open output ports.
  #[must_use]
  pub const fn new(unwired_outs: usize) -> Self {
    Self {
      steps: Vec::new(),
      wires: Vec::new(),
      unwired_outs,
      is_complete: false,
      linear_default_offset: -1,
      rewired_first_to: false,
      next_island_id: 1,
      in_slots: 0,
      out_slots: 0,
    }
  }

  /// Creates an atomic builder for a single stage (`AtomicTraversalBuilder`).
  ///
  /// `factory` creates the logic of the stage and its materialized value together, for the ids of the
  /// connections of its inlets and of its outlets.
  #[must_use]
  pub fn atomic(
    module_id: usize,
    inlets: usize,
    outlets: usize,
    factory: impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError>
      + Send
      + Sync
      + 'static,
  ) -> Self {
    let mut builder = Self::new(outlets);
    builder.push_atomic(module_id, inlets, outlets, factory);
    builder
  }

  /// Creates an atomic builder for a stage whose ports have the names `inlets` and `outlets`
  /// (`AtomicModule.shape`).
  pub(crate) fn named_atomic(
    module_id: usize,
    inlets: &[PortName],
    outlets: &[PortName],
    factory: impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError>
      + Send
      + Sync
      + 'static,
  ) -> Self {
    let mut builder = Self::new(outlets.len());
    let names = Arc::from([inlets, outlets].concat());
    builder.push_step(module_id, (inlets.len(), outlets.len()), names, factory);
    builder
  }

  /// Creates the builder of a source module, which has one open outlet.
  pub(crate) fn source_module(module: SourceModule) -> Self {
    let mut builder = Self::new(1);
    builder.out_slots = 1;
    builder.steps.push(TraversalStep::MaterializeSource(module));
    builder
  }

  /// Creates the builder of a sink module, which has one inlet.
  pub(crate) fn sink_module(module: SinkModule) -> Self {
    let mut builder = Self::new(0);
    builder.in_slots = 1;
    builder.steps.push(TraversalStep::MaterializeSink(module));
    builder
  }

  /// Creates an empty linear builder with default relative offset `-1`.
  #[must_use]
  pub const fn linear() -> Self {
    Self::new(0)
  }

  /// Appends an atomic stage to this builder.
  pub fn push_atomic(
    &mut self,
    module_id: usize,
    inlets: usize,
    outlets: usize,
    factory: impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError>
      + Send
      + Sync
      + 'static,
  ) {
    self.push_step(module_id, (inlets, outlets), Arc::from(Vec::new()), factory);
  }

  fn push_step(
    &mut self,
    module_id: usize,
    (inlets, outlets): (usize, usize),
    port_names: Arc<[PortName]>,
    factory: impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError>
      + Send
      + Sync
      + 'static,
  ) {
    self.in_slots += inlets;
    self.out_slots += outlets;
    let boxed: Box<AtomicFactoryFn> = Box::new(factory);
    self.steps.push(TraversalStep::MaterializeAtomic {
      module_id,
      inlets,
      outlets,
      input_offset: -1,
      port_names,
      factory: Arc::from(boxed),
    });
  }

  /// Wires one open output port (`out_slot -> in_slot`), decrementing `unwired_outs`.
  ///
  /// Outlets and inlets are numbered separately, each in the order in which this builder visits them.
  ///
  /// # Errors
  /// Returns an error if the builder is complete or no unwired output remains.
  pub fn wire_out(&mut self, out_slot: usize, in_slot: usize) -> Result<(), StreamError> {
    if self.is_complete {
      return Err(StreamError::from_message("cannot wire a completed TraversalBuilder"));
    }
    if self.unwired_outs == 0 {
      return Err(StreamError::from_message("no unwired output ports remain"));
    }
    self.unwired_outs -= 1;
    self.wires.push((out_slot, in_slot));
    Ok(())
  }

  /// Rewires the first `MaterializeAtomic` input offset when embedding a composite builder
  /// (`TraversalBuilder.scala:816-821,877-881`).
  ///
  /// # Errors
  /// Returns an error if the builder is already complete.
  pub fn rewire_first_to(&mut self, offset: isize) -> Result<(), StreamError> {
    if self.is_complete {
      return Err(StreamError::from_message("cannot rewire a completed TraversalBuilder"));
    }
    self.linear_default_offset = offset;
    self.rewired_first_to = true;
    for step in &mut self.steps {
      if let TraversalStep::MaterializeAtomic { input_offset, .. } = step {
        *input_offset = offset;
        break;
      }
    }
    Ok(())
  }

  /// Pushes [`NotUsed`](super::NotUsed) as a materialized value of its own.
  pub(crate) fn push_not_used(&mut self) {
    self.steps.push(TraversalStep::PushNotUsed);
  }

  /// Adds a `Keep.left` materialized-value composition instruction.
  pub fn add_keep_left(&mut self) {
    self.add_mat_compose(KeepKind::Left);
  }

  /// Adds a `Keep.right` materialized-value composition instruction.
  pub fn add_keep_right(&mut self) {
    self.add_mat_compose(KeepKind::Right);
  }

  /// Adds a `Keep.both` materialized-value composition instruction.
  pub fn add_keep_both(&mut self) {
    self.add_mat_compose(KeepKind::Both);
  }

  /// Adds a `Keep.none` materialized-value composition instruction.
  pub fn add_keep_none(&mut self) {
    self.add_mat_compose(KeepKind::None);
  }

  /// Adds a `Keep` materialized-value composition instruction (`TraversalBuilder.scala:739-748`).
  pub fn add_mat_compose(&mut self, keep: KeepKind) {
    match keep {
      | KeepKind::Left => {
        // Stack has [left, right] (right on top); Pop discards right and keeps left.
        self.steps.push(TraversalStep::Pop);
      },
      | KeepKind::Right => {
        let combine: Box<ComposeMatFn> = Box::new(|_left, right| Ok(right));
        self.steps.push(TraversalStep::Compose { combine: Arc::from(combine), reverse: true });
      },
      | KeepKind::Both => {
        let combine: Box<ComposeMatFn> = Box::new(|left, right| Ok(MatValue::new((left, right))));
        self.steps.push(TraversalStep::Compose { combine: Arc::from(combine), reverse: true });
      },
      | KeepKind::None => {
        self.steps.push(TraversalStep::Pop);
        self.steps.push(TraversalStep::Pop);
        self.steps.push(TraversalStep::PushNotUsed);
      },
    }
  }

  /// Adds a custom materialized-value combiner (`Compose(f, reverse = true)`).
  pub fn add_custom_compose(
    &mut self,
    combine: impl Fn(MatValue, MatValue) -> Result<MatValue, StreamError> + Send + Sync + 'static,
  ) {
    let boxed: Box<ComposeMatFn> = Box::new(combine);
    self.steps.push(TraversalStep::Compose { combine: Arc::from(boxed), reverse: true });
  }

  /// Adds a `Transform` step that always executes even if its result is later discarded
  /// (`PhasedFusingActorMaterializer.scala:556-560`).
  pub fn transform_mat(
    &mut self,
    transform: impl Fn(MatValue) -> Result<MatValue, StreamError> + Send + Sync + 'static,
  ) {
    self.steps.push(TraversalStep::transform(transform));
  }

  /// Wraps the current steps with `PushAttributes`/`PopAttributes` and, when
  /// `attributes.is_async()` is `true`, nests `EnterIsland`/`ExitIsland` inside them
  /// (`TraversalBuilder.scala:478-481,856-869`).
  pub fn set_attributes(&mut self, attributes: Attributes) {
    let is_async = attributes.is_async();
    let mut wrapped = Vec::with_capacity(self.steps.len() + if is_async { 4 } else { 2 });
    wrapped.push(TraversalStep::PushAttributes(attributes));
    if is_async {
      let island_id = self.next_island_id;
      self.next_island_id = self.next_island_id.saturating_add(1);
      wrapped.push(TraversalStep::EnterIsland(island_id));
    }
    wrapped.append(&mut self.steps);
    if is_async {
      wrapped.push(TraversalStep::ExitIsland);
    }
    wrapped.push(TraversalStep::PopAttributes);
    self.steps = wrapped;
  }

  /// Imports another builder's steps into this builder, remapping any `EnterIsland` IDs
  /// so imported async islands never collide with existing island IDs, and shifting its wires behind
  /// the ports that this builder visits before.
  pub fn import_steps(&mut self, mut other: Self) {
    let offset = self.next_island_id.saturating_sub(1);
    let mut max_id = self.next_island_id.saturating_sub(1);
    for step in &mut other.steps {
      if let TraversalStep::EnterIsland(island_id) = step {
        let remapped = island_id.saturating_add(offset);
        *island_id = remapped;
        if remapped > max_id {
          max_id = remapped;
        }
      }
    }
    self.next_island_id = max_id.saturating_add(1);
    self.steps.append(&mut other.steps);
    self.wires.extend(other.wires.iter().map(|&(out, input)| (out + self.out_slots, input + self.in_slots)));
    self.in_slots += other.in_slots;
    self.out_slots += other.out_slots;
    self.unwired_outs += other.unwired_outs;
  }

  /// Returns the number of inlets visited so far, which is the slot of the next one (`inSlots`).
  pub(crate) const fn in_slots(&self) -> usize {
    self.in_slots
  }

  /// Returns the number of outlets visited so far, which is the slot of the next one.
  pub(crate) const fn out_slots(&self) -> usize {
    self.out_slots
  }

  /// Returns the number of unwired output ports.
  #[must_use]
  pub const fn unwired_outs(&self) -> usize {
    self.unwired_outs
  }

  /// Returns `true` if this builder has been marked complete.
  #[must_use]
  pub const fn is_complete(&self) -> bool {
    self.is_complete
  }

  /// Returns the linear relative wiring offset.
  #[must_use]
  pub const fn linear_default_offset(&self) -> isize {
    self.linear_default_offset
  }

  /// Returns whether `rewire_first_to` was invoked.
  #[must_use]
  pub const fn is_rewired_first_to(&self) -> bool {
    self.rewired_first_to
  }

  /// Marks this builder complete once all output ports are wired
  /// (`TraversalBuilder.scala:657-676,1312-1330`).
  ///
  /// # Errors
  /// Returns an error if any output is still unwired.
  pub fn complete(&mut self) -> Result<(), StreamError> {
    if self.unwired_outs > 0 {
      return Err(StreamError::from_error(TraversalBuilderError::UnwiredOutputs { count: self.unwired_outs }));
    }
    self.is_complete = true;
    Ok(())
  }

  /// Builds the immutable [`Traversal`], rejecting if `unwired_outs > 0`
  /// (`TraversalBuilder.scala:541,847-850`).
  ///
  /// # Errors
  /// Returns an error if an output is unwired or the builder has not been marked complete.
  pub fn build_traversal(&self) -> Result<Traversal, StreamError> {
    if self.unwired_outs > 0 {
      return Err(StreamError::from_error(TraversalBuilderError::UnwiredOutputs { count: self.unwired_outs }));
    }
    if !self.is_complete {
      return Err(StreamError::from_error(TraversalBuilderError::Incomplete));
    }
    Ok(Traversal::new(self.steps.clone(), self.wires.clone(), self.linear_default_offset, self.rewired_first_to))
  }
}
