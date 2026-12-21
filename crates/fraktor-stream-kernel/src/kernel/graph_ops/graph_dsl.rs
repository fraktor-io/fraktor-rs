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

//! GraphDSL builder (`Graph.scala:1683-1980`).

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_stream_kernel_domain::graph_ops::{
  FreePortSearch, GraphBuildStatus, GraphWiringError, MatOwnerCheck, PortBounds, PortSlot,
};
use portable_atomic::{AtomicUsize, Ordering};

use super::{
  graph_edge::GraphEdge,
  mat_op::{AnyMat, BoxedCombineMatFn, BoxedMapMatFn, CombineMatFn, MapMatFn, MatOp},
  stage_node::StageNode,
  ClosedGraph, Detacher, GraphStage, Mat, PartialGraph, PortOps, ReversePortOps, StageRef,
};
use crate::kernel::{
  attributes::{AsyncBoundaryAttribute, Attributes},
  error::StreamError,
  shape::{Inlet, Outlet, Shape, UniformFanInShape, UniformFanOutShape},
  sync::Arc,
  traversal::NotUsed,
};

static NEXT_BUILDER_ID: AtomicUsize = AtomicUsize::new(1);

/// Mutable builder that records stages, wiring, and deferred materialized-value operations, then
/// finalizes into a reusable [`PartialGraph`] or [`ClosedGraph`].
pub struct GraphDsl {
  builder_id: usize,
  nodes: Vec<StageNode>,
  edges: Vec<GraphEdge>,
  ops: Vec<MatOp>,
  slot_count: usize,
  island_count: usize,
  island_attributes: Vec<Attributes>,
  status: GraphBuildStatus,
  top_level_items: usize,
  root_attributes: Attributes,
}

impl GraphDsl {
  /// Creates an empty builder with a unique ownership identity.
  #[must_use]
  pub fn new() -> Self {
    let builder_id = NEXT_BUILDER_ID.fetch_add(1, Ordering::Relaxed);
    Self {
      builder_id,
      nodes: Vec::new(),
      edges: Vec::new(),
      ops: Vec::new(),
      slot_count: 0,
      island_count: 1,
      island_attributes: vec![Attributes::none()],
      status: GraphBuildStatus::Building,
      top_level_items: 0,
      root_attributes: Attributes::none(),
    }
  }

  /// Returns the build status.
  #[must_use]
  pub const fn status(&self) -> GraphBuildStatus {
    self.status
  }

  pub(crate) fn reject(&mut self) {
    self.status = self.status.after_step(false);
  }

  /// Returns the number of stages added so far.
  #[must_use]
  pub fn stage_count(&self) -> usize {
    self.nodes.len()
  }

  /// Returns `true` when inlet `inlet` is wired.
  #[must_use]
  pub fn is_inlet_wired<T>(&self, inlet: Inlet<T>) -> bool {
    self
      .nodes
      .get(inlet.stage())
      .is_some_and(|node| inlet.port() < node.inlet_count() && node.inlet_slot(inlet.port()).wired)
  }

  /// Returns `true` when outlet `outlet` is wired.
  #[must_use]
  pub fn is_outlet_wired<T>(&self, outlet: Outlet<T>) -> bool {
    self
      .nodes
      .get(outlet.stage())
      .is_some_and(|node| outlet.port() < node.outlet_count() && node.outlet_slot(outlet.port()).wired)
  }

  /// Adds `stage`, records discarding its materialized value after creation, and returns its shape
  /// (`Builder.add`, `Graph.scala:1725-1733`).
  pub fn add<G: GraphStage>(&mut self, stage: impl Into<StageRef<G>>) -> G::Shape {
    self.add_with_attributes(stage, Attributes::none())
  }

  /// Adds `stage` with `attributes`, records discarding its materialized value after creation, and
  /// returns its shape.
  pub fn add_with_attributes<G: GraphStage>(
    &mut self,
    stage: impl Into<StageRef<G>>,
    attributes: Attributes,
  ) -> G::Shape {
    let (shape, mat) = self.add_mat_with_attributes(stage, attributes);
    self.ops.push(MatOp::Discard { slot: mat.slot() });
    shape
  }

  /// Adds `stage` and returns its shape together with an affine handle to its materialized value.
  pub fn add_mat<G: GraphStage>(&mut self, stage: impl Into<StageRef<G>>) -> (G::Shape, Mat<G::Mat>) {
    self.add_mat_with_attributes(stage, Attributes::none())
  }

  /// Adds `stage` with `attributes` and returns its shape and materialized-value handle.
  pub fn add_mat_with_attributes<G: GraphStage>(
    &mut self,
    stage: impl Into<StageRef<G>>,
    attributes: Attributes,
  ) -> (G::Shape, Mat<G::Mat>) {
    let stage_ref = stage.into();
    let index = self.nodes.len();
    let shape = stage_ref.shape(index);
    let slot = self.alloc_slot();
    let island_id = if attributes.get::<AsyncBoundaryAttribute>().is_some() {
      let id = self.island_count;
      self.island_count += 1;
      self.island_attributes.push(attributes.clone());
      id
    } else {
      0
    };
    self.nodes.push(StageNode::from_stage_ref(stage_ref, attributes, island_id));
    self.ops.push(MatOp::Create { node: index, slot });
    self.top_level_items += 1;
    self.root_attributes = Attributes::none();
    (shape, Mat::new(self.builder_id, slot))
  }

  /// Adds a fan-in `stage` with a [`Detacher`] in front of every inlet and returns the shape whose
  /// inlets are the detachers' inlets (`GraphStages.withDetachedInputs`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if connecting the detachers fails.
  pub fn add_with_detached_inputs<T, G>(
    &mut self,
    stage: impl Into<StageRef<G>>,
  ) -> Result<UniformFanInShape<T>, GraphWiringError>
  where
    T: Send + 'static,
    G: GraphStage<Shape = UniformFanInShape<T>>,
  {
    let inner = self.add(stage);
    let mut inlets = Vec::with_capacity(inner.inlets().len());
    for inner_inlet in inner.inlets() {
      let detacher = self.add(Detacher::<T>::new());
      self.connect(detacher.outlet(), *inner_inlet)?;
      inlets.push(detacher.inlet());
    }
    Ok(UniformFanInShape::new(inlets, inner.outlet()))
  }

  /// Records a deferred transformation of `mat`, executed fresh on every materialization.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::ForeignMatValue`] if `mat` belongs to another builder.
  pub fn map<M: Send + 'static, N: Send + 'static>(
    &mut self,
    mat: Mat<M>,
    f: impl Fn(M) -> N + Send + Sync + 'static,
  ) -> Result<Mat<N>, GraphWiringError> {
    MatOwnerCheck::check_owner(self.builder_id, mat.owner())?;
    let to = self.alloc_slot();
    let map_fn: BoxedMapMatFn = Box::new(move |val| {
      let typed = *val
        .downcast::<M>()
        .map_err(|_| StreamError::from_message("materialized value type mismatch in GraphDsl::map"))?;
      Ok(Box::new(f(typed)) as AnyMat)
    });
    let f_arc: MapMatFn = Arc::from(map_fn);
    self.ops.push(MatOp::Map { from: mat.slot(), to, f: f_arc });
    Ok(Mat::new(self.builder_id, to))
  }

  /// Records a deferred combination of `left` and `right`, executed fresh on every materialization.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::ForeignMatValue`] if either handle belongs to another builder.
  pub fn combine<A: Send + 'static, B: Send + 'static, R: Send + 'static>(
    &mut self,
    left: Mat<A>,
    right: Mat<B>,
    f: impl Fn(A, B) -> R + Send + Sync + 'static,
  ) -> Result<Mat<R>, GraphWiringError> {
    MatOwnerCheck::check_owner(self.builder_id, left.owner())?;
    MatOwnerCheck::check_owner(self.builder_id, right.owner())?;
    let to = self.alloc_slot();
    let combine_fn: BoxedCombineMatFn = Box::new(move |l, r| {
      let a = *l
        .downcast::<A>()
        .map_err(|_| StreamError::from_message("left materialized value type mismatch in GraphDsl::combine"))?;
      let b = *r
        .downcast::<B>()
        .map_err(|_| StreamError::from_message("right materialized value type mismatch in GraphDsl::combine"))?;
      Ok(Box::new(f(a, b)) as AnyMat)
    });
    let f_arc: CombineMatFn = Arc::from(combine_fn);
    self.ops.push(MatOp::Combine { left: left.slot(), right: right.slot(), to, f: f_arc });
    Ok(Mat::new(self.builder_id, to))
  }

  /// Explicitly discards `mat` at this point in the recorded operation order.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::ForeignMatValue`] if `mat` belongs to another builder.
  pub fn discard<M>(&mut self, mat: Mat<M>) -> Result<(), GraphWiringError> {
    MatOwnerCheck::check_owner(self.builder_id, mat.owner())?;
    self.ops.push(MatOp::Discard { slot: mat.slot() });
    Ok(())
  }

  /// Allocates a [`NotUsed`] materialized-value handle owned by this builder.
  pub fn not_used(&mut self) -> Mat<NotUsed> {
    let slot = self.alloc_slot();
    self.ops.push(MatOp::NotUsed { slot });
    Mat::new(self.builder_id, slot)
  }

  /// Embeds every stage, wire, and value operation of `graph` without additional attributes.
  pub fn add_partial<S: Shape, M: Send + 'static>(&mut self, graph: &PartialGraph<S, M>) -> (S, Mat<M>) {
    self.add_partial_with_attributes(graph, &Attributes::none())
  }

  /// Embeds `graph` under `inherited` attributes, reindexing all stages, edges, value slots, and
  /// the returned shape.
  pub fn add_partial_with_attributes<S: Shape, M: Send + 'static>(
    &mut self,
    graph: &PartialGraph<S, M>,
    inherited: &Attributes,
  ) -> (S, Mat<M>) {
    let node_offset = self.nodes.len();
    let slot_offset = self.slot_count;
    let combined_attrs = inherited.and(graph.attributes());
    self.top_level_items += 1;
    self.root_attributes = if self.top_level_items == 1 { combined_attrs.clone() } else { Attributes::none() };
    let enters_new_island = combined_attrs.get::<AsyncBoundaryAttribute>().is_some();
    let island_base = self.island_count;
    for node in &graph.nodes {
      let mut cloned = node.clone();
      cloned.conceal_ports();
      cloned.prepend_attributes(&combined_attrs);
      let remapped = if enters_new_island {
        island_base + node.island_id()
      } else if node.island_id() == 0 {
        0
      } else {
        island_base + (node.island_id() - 1)
      };
      cloned.set_island_id(remapped);
      self.nodes.push(cloned);
    }
    self.island_count += if enters_new_island { graph.island_count } else { graph.island_count.saturating_sub(1) };
    let first_island = usize::from(!enters_new_island);
    for inner_attrs in graph.island_attributes.iter().skip(first_island) {
      self.island_attributes.push(combined_attrs.and(inner_attrs));
    }
    self.edges.extend(graph.edges.iter().map(|edge| edge.offset(node_offset)));
    for op in &graph.ops {
      match op.reindex(node_offset, slot_offset) {
        | Some(reindexed) => self.ops.push(reindexed),
        | None => self.reject(),
      }
    }
    match MatOwnerCheck::reindex(self.slot_count, graph.slot_count) {
      | Some(next_slot_count) => self.slot_count = next_slot_count,
      | None => self.reject(),
    }
    let reindexed_shape = graph.shape.reindex(node_offset);
    let root_slot = match MatOwnerCheck::reindex(graph.root_slot, slot_offset) {
      | Some(slot) => slot,
      | None => {
        self.reject();
        graph.root_slot
      },
    };
    let root = Mat::new(self.builder_id, root_slot);
    (reindexed_shape, root)
  }

  /// Starts chained port operations from `outlet` (`~>`).
  pub fn from<T>(&mut self, outlet: Outlet<T>) -> PortOps<'_, T> {
    PortOps::new(self, outlet)
  }

  /// Starts chained port operations from the target inlet (`<~`).
  pub fn to<T>(&mut self, inlet: Inlet<T>) -> ReversePortOps<'_, T> {
    ReversePortOps::new(self, inlet)
  }

  /// Wires `from` to `to`, rejecting the builder when either port does not exist or is already
  /// wired (`Graph.scala:1711-1725`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if the builder was rejected, either port is out of bounds, or
  /// either port is already wired.
  pub fn connect<T>(&mut self, from: Outlet<T>, to: Inlet<T>) -> Result<(), GraphWiringError> {
    self.status.ensure_building()?;
    let wired = self.wire_pair(from.stage(), from.port(), to.stage(), to.port());
    self.status = self.status.after_step(wired.is_ok());
    wired
  }

  /// Wires `from` to the lowest free inlet of `junction` (`~>` auto allocation,
  /// `Graph.scala:1865-1920`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if no free inlet exists or wiring fails.
  pub fn connect_to_fan_in<T>(
    &mut self,
    from: Outlet<T>,
    junction: &UniformFanInShape<T>,
  ) -> Result<Inlet<T>, GraphWiringError> {
    self.status.ensure_building()?;
    let mut search = FreePortSearch::new();
    for (index, inlet) in junction.inlets().iter().enumerate() {
      if let Err(err) = self.check_inlet_bounds(inlet.stage(), inlet.port()) {
        self.status = self.status.after_step(false);
        return Err(err);
      }
      search = search.offer(index, self.nodes[inlet.stage()].inlet_slot(inlet.port()));
    }
    let picked = search.result().map(|index| junction.in_port(index));
    let outcome =
      picked.and_then(|inlet| self.wire_pair(from.stage(), from.port(), inlet.stage(), inlet.port()).map(|()| inlet));
    self.status = self.status.after_step(outcome.is_ok());
    outcome
  }

  /// Wires the lowest free outlet of `junction` to `to` (`<~` auto allocation,
  /// `Graph.scala:1865-1920`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if no free outlet exists or wiring fails.
  pub fn connect_from_fan_out<T>(
    &mut self,
    junction: &UniformFanOutShape<T>,
    to: Inlet<T>,
  ) -> Result<Outlet<T>, GraphWiringError> {
    self.status.ensure_building()?;
    let mut search = FreePortSearch::new();
    for (index, outlet) in junction.outlets().iter().enumerate() {
      if let Err(err) = self.check_outlet_bounds(outlet.stage(), outlet.port()) {
        self.status = self.status.after_step(false);
        return Err(err);
      }
      search = search.offer(index, self.nodes[outlet.stage()].outlet_slot(outlet.port()));
    }
    let picked = search.result().map(|index| junction.out(index));
    let outcome =
      picked.and_then(|outlet| self.wire_pair(outlet.stage(), outlet.port(), to.stage(), to.port()).map(|()| outlet));
    self.status = self.status.after_step(outcome.is_ok());
    outcome
  }

  /// Finalizes a reusable [`PartialGraph`] exposing `shape` and materializing `root`.
  ///
  /// Every port in `shape` must exist, be unwired, and appear at most once; every other port in
  /// the builder must be wired (`Graph.scala:1795-1818`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if `root` belongs to another builder, any port in `shape` is
  /// invalid/wired/duplicated, or any non-exposed port remains unwired.
  pub fn build_partial<S: Shape, M: Send + 'static>(
    mut self,
    shape: S,
    root: Mat<M>,
  ) -> Result<PartialGraph<S, M>, GraphWiringError> {
    self.status.ensure_building()?;
    MatOwnerCheck::check_owner(self.builder_id, root.owner())?;
    for (stage, port) in shape.inlet_ports() {
      self.check_inlet_bounds(stage, port)?;
      let slot = self.nodes[stage].inlet_slot(port);
      if slot.wired || slot.exposed {
        self.status = self.status.finalize(false);
        return Err(GraphWiringError::AlreadyWired);
      }
      self.nodes[stage].set_inlet_slot(port, slot.expose());
    }
    for (stage, port) in shape.outlet_ports() {
      self.check_outlet_bounds(stage, port)?;
      let slot = self.nodes[stage].outlet_slot(port);
      if slot.wired || slot.exposed {
        self.status = self.status.finalize(false);
        return Err(GraphWiringError::AlreadyWired);
      }
      self.nodes[stage].set_outlet_slot(port, slot.expose());
    }
    self.finalize()?;
    if let Some(root) = self.island_attributes.first_mut() {
      *root = Attributes::none();
    }
    Ok(PartialGraph::new(self.nodes, self.edges, self.ops, self.slot_count, root.slot(), self.island_attributes, shape))
  }

  /// Finalizes a closed graph with materialized value `root` into a reusable [`ClosedGraph`].
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if `root` belongs to another builder or any port remains open.
  pub fn build<M: Send + 'static>(mut self, root: Mat<M>) -> Result<ClosedGraph<M>, GraphWiringError> {
    self.status.ensure_building()?;
    MatOwnerCheck::check_owner(self.builder_id, root.owner())?;
    self.finalize()?;
    Ok(ClosedGraph::new(
      self.nodes,
      self.edges,
      self.ops,
      self.slot_count,
      root.slot(),
      self.root_attributes,
      self.island_attributes,
    ))
  }

  /// Finalizes a closed graph that materializes [`NotUsed`].
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if the builder was rejected or any port remains open.
  pub fn build_closed(mut self) -> Result<ClosedGraph<NotUsed>, GraphWiringError> {
    let root = self.not_used();
    self.build(root)
  }

  fn alloc_slot(&mut self) -> usize {
    let slot = self.slot_count;
    self.slot_count += 1;
    slot
  }

  fn check_inlet_bounds(&self, stage: usize, port: usize) -> Result<(), GraphWiringError> {
    let port_count = self.nodes.get(stage).map_or(0, StageNode::inlet_count);
    PortBounds::check(stage, port, self.nodes.len(), port_count)
  }

  fn check_outlet_bounds(&self, stage: usize, port: usize) -> Result<(), GraphWiringError> {
    let port_count = self.nodes.get(stage).map_or(0, StageNode::outlet_count);
    PortBounds::check(stage, port, self.nodes.len(), port_count)
  }

  fn finalize(&mut self) -> Result<(), GraphWiringError> {
    self.status.ensure_building()?;
    let all_settled = self.nodes.iter().all(StageNode::all_settled);
    self.status = self.status.finalize(all_settled);
    match self.status {
      | GraphBuildStatus::Built => Ok(()),
      | GraphBuildStatus::Building | GraphBuildStatus::Rejected => Err(GraphWiringError::UnwiredPort),
    }
  }

  fn wire_pair(
    &mut self,
    from_stage: usize,
    from_port: usize,
    to_stage: usize,
    to_port: usize,
  ) -> Result<(), GraphWiringError> {
    self.check_outlet_bounds(from_stage, from_port)?;
    self.check_inlet_bounds(to_stage, to_port)?;
    let out_slot: PortSlot = self.nodes[from_stage].outlet_slot(from_port).wire()?;
    let in_slot: PortSlot = self.nodes[to_stage].inlet_slot(to_port).wire()?;
    self.nodes[from_stage].set_outlet_slot(from_port, out_slot);
    self.nodes[to_stage].set_inlet_slot(to_port, in_slot);
    self.edges.push(GraphEdge { from_stage, from_port, to_stage, to_port });
    Ok(())
  }
}

impl Default for GraphDsl {
  fn default() -> Self {
    Self::new()
  }
}
