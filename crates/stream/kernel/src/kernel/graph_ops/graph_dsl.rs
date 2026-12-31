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

use alloc::vec::Vec;
use core::any::type_name;

use fraktor_stream_domain::graph_ops::{
  FreePortSearch, GraphWiringError, MatOwnerCheck, PortBounds, PortName, PortSlot,
};
use portable_atomic::{AtomicUsize, Ordering};

use super::{
  mat_slots::MatSlots, stage_node::StageNode, ClosedGraph, Detacher, GraphStage, Mat, PartialGraph, PortOps,
  ReversePortOps, StageRef,
};
use crate::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::StreamError,
  operators::basic_sources_sinks::MaybePromise,
  shape::{Inlet, Outlet, Shape, UniformFanInShape, UniformFanOutShape},
  traversal::{MatValue, NotUsed, SinkModule, SourceModule, TraversalBuilder},
};

static NEXT_BUILDER_ID: AtomicUsize = AtomicUsize::new(1);

/// Mutable builder that records stages, wiring, and deferred materialized-value operations as the
/// steps of one traversal, then finalizes into a reusable [`PartialGraph`] or [`ClosedGraph`].
///
/// A wiring that fails returns its error and leaves every port and wire as it was, so the builder can go
/// on after it (`Builder.addEdge`, `Graph.scala:1711-1723`).
pub struct GraphDsl {
  builder_id: usize,
  nodes: Vec<StageNode>,
  /// Holds the [`MatSlots`] of this builder as its only materialized value.
  traversal: TraversalBuilder,
  slot_count: usize,
  top_level_items: usize,
  root_attributes: Attributes,
}

impl GraphDsl {
  /// Creates an empty builder with a unique ownership identity.
  #[must_use]
  pub fn new() -> Self {
    let builder_id = NEXT_BUILDER_ID.fetch_add(1, Ordering::Relaxed);
    let mut traversal = TraversalBuilder::linear();
    traversal.push_not_used();
    traversal.transform_mat(|_| Ok(MatValue::new(MatSlots::default())));
    Self {
      builder_id,
      nodes: Vec::new(),
      traversal,
      slot_count: 0,
      top_level_items: 0,
      root_attributes: Attributes::none(),
    }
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
      .is_some_and(|node| inlet.port() < node.inlet_count() && node.inlet(inlet.port()).0.wired)
  }

  /// Returns `true` when outlet `outlet` is wired.
  #[must_use]
  pub fn is_outlet_wired<T>(&self, outlet: Outlet<T>) -> bool {
    self
      .nodes
      .get(outlet.stage())
      .is_some_and(|node| outlet.port() < node.outlet_count() && node.outlet(outlet.port()).0.wired)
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
    self.discard_slot(mat.slot());
    shape
  }

  /// Adds `stage` and returns its shape together with an affine handle to its materialized value.
  pub fn add_mat<G: GraphStage>(&mut self, stage: impl Into<StageRef<G>>) -> (G::Shape, Mat<G::Mat>) {
    self.add_mat_with_attributes(stage, Attributes::none())
  }

  /// Adds `stage` with `attributes` and returns its shape and materialized-value handle.
  ///
  /// The stage gets an island of its own when its [`GraphStage::initial_attributes`] or
  /// `attributes` hold an async boundary or a dispatcher
  /// (`Attributes.scala:86-92`, `GraphStage.scala:73-84`, `TraversalBuilder.scala:478-481`).
  pub fn add_mat_with_attributes<G: GraphStage>(
    &mut self,
    stage: impl Into<StageRef<G>>,
    attributes: Attributes,
  ) -> (G::Shape, Mat<G::Mat>) {
    let stage_ref = stage.into();
    let effective = stage_ref.initial_attributes().and(&attributes);
    self.add_mat_raw(stage_ref, effective)
  }

  /// Adds `stage` using `attributes` directly, without re-applying `stage.initial_attributes()`.
  /// Used by [`GraphFragment::from_stage`](super::GraphFragment::from_stage) so the fragment's
  /// outer attributes hold `initial_attributes` and remain overridable by `add_attributes` /
  /// `with_attributes`.
  pub(crate) fn add_mat_raw<G: GraphStage>(
    &mut self,
    stage_ref: StageRef<G>,
    attributes: Attributes,
  ) -> (G::Shape, Mat<G::Mat>) {
    let index = self.nodes.len();
    let shape = stage_ref.shape(index);
    let inlets: Vec<PortName> = (0..stage_ref.inlet_count()).map(|port| stage_ref.inlet_name(port)).collect();
    let outlets: Vec<PortName> = (0..stage_ref.outlet_count()).map(|port| stage_ref.outlet_name(port)).collect();
    let (in_slots, out_slots) = (self.traversal.in_slots(), self.traversal.out_slots());
    self.nodes.push(StageNode::new(inlets.iter().copied(), outlets.iter().copied(), in_slots, out_slots));
    let mut atomic = TraversalBuilder::named_atomic(index, &inlets, &outlets, move |ins, outs, cx| {
      let (mut logic, mat) = stage_ref.create_logic_and_materialized_value(ins, outs, cx)?;
      logic.complete_with(type_name::<G>(), cx.inherited());
      Ok((logic, MatValue::new(mat)))
    });
    atomic.set_attributes(attributes);
    (shape, self.import_module(atomic))
  }

  /// Adds a source module, whose publisher emits elements of type `Out`, with the outlet `name`.
  pub(crate) fn add_source_module<Out, M>(&mut self, name: PortName, module: SourceModule) -> (Outlet<Out>, Mat<M>) {
    let index = self.nodes.len();
    self.nodes.push(StageNode::new([], [name], self.traversal.in_slots(), self.traversal.out_slots()));
    (Outlet::new(index, 0), self.import_module(TraversalBuilder::source_module(module)))
  }

  /// Adds a sink module, which takes a publisher of elements of type `In`, with the inlet `name`.
  pub(crate) fn add_sink_module<In, M>(&mut self, name: PortName, module: SinkModule) -> (Inlet<In>, Mat<M>) {
    let index = self.nodes.len();
    self.nodes.push(StageNode::new([name], [], self.traversal.in_slots(), self.traversal.out_slots()));
    (Inlet::new(index, 0), self.import_module(TraversalBuilder::sink_module(module)))
  }

  fn import_module<M>(&mut self, atomic: TraversalBuilder) -> Mat<M> {
    let slot = self.import(atomic);
    self.top_level_items += 1;
    self.root_attributes = Attributes::none();
    Mat::new(self.builder_id, slot)
  }

  /// Adds a fan-in `stage` with a [`Detacher`] in front of every inlet and returns the shape whose
  /// inlets are the detachers' inlets (`GraphStages.withDetachedInputs`, `GraphStages.scala:538-548`).
  ///
  /// The outlet keeps its element type `O`, which may differ from the element type `T` of the inlets.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if connecting the detachers fails.
  pub fn add_with_detached_inputs<T, O, G>(
    &mut self,
    stage: impl Into<StageRef<G>>,
  ) -> Result<UniformFanInShape<T, O>, GraphWiringError>
  where
    T: Send + 'static,
    G: GraphStage<Shape = UniformFanInShape<T, O>>,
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
    let (from, to) = (mat.slot(), self.alloc_slot());
    self.update_slots(move |slots| {
      let typed = slots
        .take(from)?
        .downcast::<M>()
        .map_err(|_| StreamError::from_message("materialized value type mismatch in GraphDsl::map"))?;
      slots.put(to, MatValue::new(f(typed)));
      Ok(())
    });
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
    let (left, right, to) = (left.slot(), right.slot(), self.alloc_slot());
    self.update_slots(move |slots| {
      let a = slots
        .take(left)?
        .downcast::<A>()
        .map_err(|_| StreamError::from_message("left materialized value type mismatch in GraphDsl::combine"))?;
      let b = slots
        .take(right)?
        .downcast::<B>()
        .map_err(|_| StreamError::from_message("right materialized value type mismatch in GraphDsl::combine"))?;
      slots.put(to, MatValue::new(f(a, b)));
      Ok(())
    });
    Ok(Mat::new(self.builder_id, to))
  }

  /// Explicitly discards `mat` at this point in the recorded operation order.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::ForeignMatValue`] if `mat` belongs to another builder.
  pub fn discard<M>(&mut self, mat: Mat<M>) -> Result<(), GraphWiringError> {
    MatOwnerCheck::check_owner(self.builder_id, mat.owner())?;
    self.discard_slot(mat.slot());
    Ok(())
  }

  /// Allocates a [`NotUsed`] materialized-value handle owned by this builder.
  pub fn not_used(&mut self) -> Mat<NotUsed> {
    let slot = self.alloc_slot();
    self.update_slots(move |slots| {
      slots.put(slot, MatValue::not_used());
      Ok(())
    });
    Mat::new(self.builder_id, slot)
  }

  /// Adds an outlet that emits the value of `mat` once per materialization and then completes, and
  /// hands `mat` back (`Builder.materializedValue`, `Graph.scala:1787-1791`).
  ///
  /// Call it again with the returned handle for another outlet of the same value. Feeding the
  /// outlet to the stage that produces the value can deadlock the stream.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::ForeignMatValue`] if `mat` belongs to another builder.
  pub fn materialized_value<M: Clone + Send + 'static>(
    &mut self,
    mat: Mat<M>,
  ) -> Result<(Outlet<M>, Mat<M>), GraphWiringError> {
    let (outlet, promise) = Source::maybe().graph().add_to(self)?;
    let mat = self.combine(mat, promise, |value: M, promise: MaybePromise<M>| {
      let first = promise.try_success(Some(value.clone()));
      debug_assert!(first, "a new materialization has a new promise");
      value
    })?;
    Ok((outlet, mat))
  }

  /// Embeds every stage, wire, and value operation of `graph` without additional attributes.
  pub fn add_partial<S: Shape, M: Send + 'static>(&mut self, graph: &PartialGraph<S, M>) -> (S, Mat<M>) {
    self.add_partial_with_attributes(graph, &Attributes::none())
  }

  /// Embeds `graph` under `inherited` attributes, reindexing all stages, wires, and the returned
  /// shape.
  ///
  /// The graph gets an island of its own when the attributes hold an async boundary or a dispatcher
  /// (`Attributes.scala:86-92`, `TraversalBuilder.scala:478-481`).
  pub fn add_partial_with_attributes<S: Shape, M: Send + 'static>(
    &mut self,
    graph: &PartialGraph<S, M>,
    inherited: &Attributes,
  ) -> (S, Mat<M>) {
    let node_offset = self.nodes.len();
    let combined_attrs = inherited.and(graph.attributes());
    self.top_level_items += 1;
    self.root_attributes = if self.top_level_items == 1 { combined_attrs.clone() } else { Attributes::none() };
    let (in_slots, out_slots) = (self.traversal.in_slots(), self.traversal.out_slots());
    self.nodes.extend(graph.nodes.iter().map(|node| node.embedded(in_slots, out_slots)));
    let mut traversal = graph.traversal.clone();
    traversal.set_attributes(combined_attrs);
    let slot = self.import(traversal);
    (graph.shape.reindex(node_offset), Mat::new(self.builder_id, slot))
  }

  /// Starts chained port operations from `outlet` (`~>`).
  pub fn from<T>(&mut self, outlet: Outlet<T>) -> PortOps<'_, T> {
    PortOps::new(self, outlet)
  }

  /// Starts chained port operations from the target inlet (`<~`).
  ///
  /// The arrow starts at an inlet:
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_stream_kernel::kernel::{
  ///   dsl::{Sink, Source},
  ///   graph_ops::GraphDsl,
  /// };
  ///
  /// let mut b = GraphDsl::new();
  /// let (outlet, _mat) = Source::single(1).graph().add_to(&mut b).unwrap();
  /// let (inlet, _mat) = Sink::<i32, _>::ignore().graph().add_to(&mut b).unwrap();
  /// b.to(inlet).from(outlet).unwrap();
  /// ```
  ///
  /// An outlet, which is also the shape of a source, does not compile there:
  ///
  /// ```compile_fail
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_stream_kernel::kernel::{
  ///   dsl::{Sink, Source},
  ///   graph_ops::GraphDsl,
  /// };
  ///
  /// let mut b = GraphDsl::new();
  /// let (outlet, _mat) = Source::single(1).graph().add_to(&mut b).unwrap();
  /// let (other, _mat) = Source::single(1).graph().add_to(&mut b).unwrap();
  /// b.to(other).from(outlet).unwrap();
  /// ```
  ///
  /// Neither does a source:
  ///
  /// ```compile_fail
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_stream_kernel::kernel::{
  ///   dsl::{Sink, Source},
  ///   graph_ops::GraphDsl,
  /// };
  ///
  /// let mut b = GraphDsl::new();
  /// let (outlet, _mat) = Source::single(1).graph().add_to(&mut b).unwrap();
  /// b.to(Source::single(1)).from(outlet).unwrap();
  /// ```
  pub fn to<T>(&mut self, inlet: Inlet<T>) -> ReversePortOps<'_, T> {
    ReversePortOps::new(self, inlet)
  }

  /// Wires `from` to `to` (`Builder.addEdge`, `Graph.scala:1711-1723`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::AlreadyWired`] with the name of the port that is already wired, the
  /// outlet if both are, and [`GraphWiringError::UnknownPort`] for a port that this builder does not
  /// have. No port changes then, and the builder accepts further wiring.
  pub fn connect<T>(&mut self, from: Outlet<T>, to: Inlet<T>) -> Result<(), GraphWiringError> {
    self.check_outlet_bounds(from.stage(), from.port())?;
    let outlet = self.nodes[from.stage()].outlet(from.port());
    if let Err(unknown) = self.check_inlet_bounds(to.stage(), to.port()) {
      return outlet.0.wire(outlet.1).and(Err(unknown));
    }
    let inlet = self.nodes[to.stage()].inlet(to.port());
    let (out_slot, in_slot, wired) = PortSlot::connect(outlet, inlet);
    if wired.is_ok() {
      let wire = (self.nodes[from.stage()].out_slot(from.port()), self.nodes[to.stage()].in_slot(to.port()));
      self.traversal.wire_out(wire.0, wire.1).map_err(|_| GraphWiringError::AlreadyWired(outlet.1))?;
    }
    self.nodes[from.stage()].set_outlet_slot(from.port(), out_slot);
    self.nodes[to.stage()].set_inlet_slot(to.port(), in_slot);
    wired
  }

  /// Wires `from` to the lowest free inlet of `junction` (`outlet ~> fanIn`,
  /// `Graph.scala:1858-1867`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::NoFreeInlet`] if every inlet of `junction` is wired, and otherwise
  /// what [`connect`](Self::connect) returns. The builder accepts further wiring.
  pub fn connect_to_fan_in<T, O>(
    &mut self,
    from: Outlet<T>,
    junction: &UniformFanInShape<T, O>,
  ) -> Result<Inlet<T>, GraphWiringError> {
    let inlet = self.free_inlet(junction)?;
    self.connect(from, inlet).map(|()| inlet)
  }

  /// Wires the lowest free outlet of `junction` to `to` (`inlet <~ fanOut`,
  /// `Graph.scala:1902-1911`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::NoFreeOutlet`] if every outlet of `junction` is wired, and otherwise
  /// what [`connect`](Self::connect) returns. The builder accepts further wiring.
  pub fn connect_from_fan_out<I, T>(
    &mut self,
    junction: &UniformFanOutShape<I, T>,
    to: Inlet<T>,
  ) -> Result<Outlet<T>, GraphWiringError> {
    let outlet = self.free_outlet(junction)?;
    self.connect(outlet, to).map(|()| outlet)
  }

  /// Returns the lowest free inlet of `junction` (`findIn`, `Graph.scala:1838-1843`).
  pub(super) fn free_inlet<T, O>(&self, junction: &UniformFanInShape<T, O>) -> Result<Inlet<T>, GraphWiringError> {
    let mut search = FreePortSearch::new();
    for (index, inlet) in junction.inlets().iter().enumerate() {
      self.check_inlet_bounds(inlet.stage(), inlet.port())?;
      search = search.offer(index, self.nodes[inlet.stage()].inlet(inlet.port()).0);
    }
    if let Some(index) = search.result() {
      return Ok(junction.in_port(index));
    }
    let hub = junction.outlet();
    self.check_outlet_bounds(hub.stage(), hub.port())?;
    Err(GraphWiringError::NoFreeInlet(self.nodes[hub.stage()].outlet(hub.port()).1.owner()))
  }

  /// Returns the lowest free outlet of `junction` (`findOut`, `Graph.scala:1830-1835`).
  pub(super) fn free_outlet<I, T>(&self, junction: &UniformFanOutShape<I, T>) -> Result<Outlet<T>, GraphWiringError> {
    let mut search = FreePortSearch::new();
    for (index, outlet) in junction.outlets().iter().enumerate() {
      self.check_outlet_bounds(outlet.stage(), outlet.port())?;
      search = search.offer(index, self.nodes[outlet.stage()].outlet(outlet.port()).0);
    }
    if let Some(index) = search.result() {
      return Ok(junction.out(index));
    }
    let hub = junction.inlet();
    self.check_inlet_bounds(hub.stage(), hub.port())?;
    Err(GraphWiringError::NoFreeOutlet(self.nodes[hub.stage()].inlet(hub.port()).1.owner()))
  }

  /// Finalizes a reusable [`PartialGraph`] exposing `shape` and materializing `root`.
  ///
  /// Every port in `shape` must exist, be unwired, and appear at most once; every other port in
  /// the builder must be wired (`Graph.scala:1795-1821`).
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
    MatOwnerCheck::check_owner(self.builder_id, root.owner())?;
    for (stage, port) in shape.inlet_ports() {
      self.check_inlet_bounds(stage, port)?;
      let (slot, name) = self.nodes[stage].inlet(port);
      if slot.wired || slot.exposed {
        return Err(GraphWiringError::AlreadyWired(name));
      }
      self.nodes[stage].set_inlet_slot(port, slot.expose());
    }
    for (stage, port) in shape.outlet_ports() {
      self.check_outlet_bounds(stage, port)?;
      let (slot, name) = self.nodes[stage].outlet(port);
      if slot.wired || slot.exposed {
        return Err(GraphWiringError::AlreadyWired(name));
      }
      self.nodes[stage].set_outlet_slot(port, slot.expose());
    }
    self.check_settled()?;
    self.keep_root(root.slot());
    Ok(PartialGraph::new(self.nodes, self.traversal, shape))
  }

  /// Finalizes a closed graph with materialized value `root` into a reusable [`ClosedGraph`].
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if `root` belongs to another builder or any port remains open.
  pub fn build<M: Send + 'static>(mut self, root: Mat<M>) -> Result<ClosedGraph<M>, GraphWiringError> {
    MatOwnerCheck::check_owner(self.builder_id, root.owner())?;
    self.check_settled()?;
    self.keep_root(root.slot());
    self.traversal.complete().map_err(|_| GraphWiringError::UnwiredPort)?;
    let traversal = self.traversal.build_traversal().map_err(|_| GraphWiringError::UnwiredPort)?;
    Ok(ClosedGraph::new(traversal, self.nodes.len(), self.root_attributes))
  }

  /// Finalizes a closed graph that materializes [`NotUsed`].
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if any port remains open.
  pub fn build_closed(mut self) -> Result<ClosedGraph<NotUsed>, GraphWiringError> {
    let root = self.not_used();
    self.build(root)
  }

  /// Appends `part`, which pushes one materialized value, and keeps that value in a new slot.
  fn import(&mut self, part: TraversalBuilder) -> usize {
    let slot = self.alloc_slot();
    self.traversal.import_steps(part);
    self.traversal.add_custom_compose(move |slots, value| {
      MatSlots::update(slots, |slots| {
        slots.put(slot, value);
        Ok(())
      })
    });
    slot
  }

  fn update_slots(&mut self, update: impl Fn(&mut MatSlots) -> Result<(), StreamError> + Send + Sync + 'static) {
    self.traversal.transform_mat(move |slots| MatSlots::update(slots, &update));
  }

  fn discard_slot(&mut self, slot: usize) {
    self.update_slots(move |slots| slots.take(slot).map(drop));
  }

  /// Leaves the value of `slot` as the materialized value of the traversal.
  fn keep_root(&mut self, slot: usize) {
    self.traversal.transform_mat(move |slots| MatSlots::into_root(slots, slot));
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

  /// Checks that the open ports are those of the resulting shape (`Graph.scala:1814-1818`).
  fn check_settled(&self) -> Result<(), GraphWiringError> {
    if self.nodes.iter().all(StageNode::all_settled) {
      Ok(())
    } else {
      Err(GraphWiringError::UnwiredPort)
    }
  }
}

impl Default for GraphDsl {
  fn default() -> Self {
    Self::new()
  }
}
