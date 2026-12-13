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

use alloc::{vec, vec::Vec};

use fraktor_stream_kernel_domain::graph_ops::{FreePortSearch, GraphBuildStatus, GraphWiringError, PortSlot};

use super::{
  graph_edge::GraphEdge, stage_node::StageNode, Detacher, GraphStage, Inlet, Outlet, PartialGraph, PartialGraphPorts,
  PortOps, ReversePortOps, UniformFanInShape, UniformFanOutShape,
};
use crate::kernel::{
  interpreter::{Connection, GraphInterpreter},
  stage::StageLogic,
};

/// Mutable builder that adds stages, wires their ports, and checks that no port is left open.
pub struct GraphDsl {
  nodes: Vec<StageNode>,
  edges: Vec<GraphEdge>,
  exposed_inlets: Vec<(usize, usize)>,
  exposed_outlets: Vec<(usize, usize)>,
  status: GraphBuildStatus,
}

impl GraphDsl {
  /// Creates an empty builder.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      nodes: Vec::new(),
      edges: Vec::new(),
      exposed_inlets: Vec::new(),
      exposed_outlets: Vec::new(),
      status: GraphBuildStatus::Building,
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
    self.nodes[inlet.stage()].inlet_slot(inlet.port()).wired
  }

  /// Returns `true` when outlet `outlet` is wired.
  #[must_use]
  pub fn is_outlet_wired<T>(&self, outlet: Outlet<T>) -> bool {
    self.nodes[outlet.stage()].outlet_slot(outlet.port()).wired
  }

  /// Adds `stage` and returns its shape (`Builder.add`, `Graph.scala:1700-1709`).
  pub fn add<G: GraphStage>(&mut self, stage: G) -> G::Shape {
    let index = self.nodes.len();
    let shape = stage.shape(index);
    self.nodes.push(StageNode::from_stage(stage));
    shape
  }

  /// Adds a fan-in `stage` with a [`Detacher`] in front of every inlet and returns the shape whose
  /// inlets are the detachers' inlets (`GraphStages.withDetachedInputs`).
  pub fn add_with_detached_inputs<T, G>(&mut self, stage: G) -> Result<UniformFanInShape<T>, GraphWiringError>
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

  /// Adds every stage and wire of `graph` and returns its exposed ports.
  pub fn add_partial(&mut self, graph: PartialGraph) -> PartialGraphPorts {
    let offset = self.nodes.len();
    for mut node in graph.nodes {
      node.conceal_ports();
      self.nodes.push(node);
    }
    self.edges.extend(graph.edges.into_iter().map(|edge| edge.offset(offset)));
    let inlets = graph.exposed_inlets.into_iter().map(|(stage, port)| (stage + offset, port)).collect();
    let outlets = graph.exposed_outlets.into_iter().map(|(stage, port)| (stage + offset, port)).collect();
    PartialGraphPorts::new(inlets, outlets)
  }

  /// Starts chained port operations from `outlet` (`~>`).
  pub fn from<T>(&mut self, outlet: Outlet<T>) -> PortOps<'_, T> {
    PortOps::new(self, outlet)
  }

  /// Starts chained port operations from the target inlet (`<~`).
  pub fn to<T>(&mut self, inlet: Inlet<T>) -> ReversePortOps<'_, T> {
    ReversePortOps::new(self, inlet)
  }

  /// Wires `from` to `to`, rejecting the builder when either port is already wired
  /// (`Graph.scala:1711-1725`).
  pub fn connect<T>(&mut self, from: Outlet<T>, to: Inlet<T>) -> Result<(), GraphWiringError> {
    self.status.ensure_building()?;
    let wired = self.wire_pair(from.stage(), from.port(), to.stage(), to.port());
    self.status = self.status.after_step(wired.is_ok());
    wired
  }

  /// Wires `from` to the lowest free inlet of `junction` (`~>` auto allocation,
  /// `Graph.scala:1865-1920`).
  pub fn connect_to_fan_in<T>(
    &mut self,
    from: Outlet<T>,
    junction: &UniformFanInShape<T>,
  ) -> Result<Inlet<T>, GraphWiringError> {
    self.status.ensure_building()?;
    let search = junction.inlets().iter().enumerate().fold(FreePortSearch::new(), |search, (index, inlet)| {
      search.offer(index, self.nodes[inlet.stage()].inlet_slot(inlet.port()))
    });
    let picked = search.result().map(|index| junction.in_port(index));
    let outcome =
      picked.and_then(|inlet| self.wire_pair(from.stage(), from.port(), inlet.stage(), inlet.port()).map(|()| inlet));
    self.status = self.status.after_step(outcome.is_ok());
    outcome
  }

  /// Wires the lowest free outlet of `junction` to `to` (`<~` auto allocation,
  /// `Graph.scala:1865-1920`).
  pub fn connect_from_fan_out<T>(
    &mut self,
    junction: &UniformFanOutShape<T>,
    to: Inlet<T>,
  ) -> Result<Outlet<T>, GraphWiringError> {
    self.status.ensure_building()?;
    let search = junction.outlets().iter().enumerate().fold(FreePortSearch::new(), |search, (index, outlet)| {
      search.offer(index, self.nodes[outlet.stage()].outlet_slot(outlet.port()))
    });
    let picked = search.result().map(|index| junction.out(index));
    let outcome =
      picked.and_then(|outlet| self.wire_pair(outlet.stage(), outlet.port(), to.stage(), to.port()).map(|()| outlet));
    self.status = self.status.after_step(outcome.is_ok());
    outcome
  }

  /// Exposes `inlet` as an open port of the resulting shape.
  pub fn expose_inlet<T>(&mut self, inlet: Inlet<T>) {
    let node = &mut self.nodes[inlet.stage()];
    node.set_inlet_slot(inlet.port(), node.inlet_slot(inlet.port()).expose());
    self.exposed_inlets.push((inlet.stage(), inlet.port()));
  }

  /// Exposes `outlet` as an open port of the resulting shape.
  pub fn expose_outlet<T>(&mut self, outlet: Outlet<T>) {
    let node = &mut self.nodes[outlet.stage()];
    node.set_outlet_slot(outlet.port(), node.outlet_slot(outlet.port()).expose());
    self.exposed_outlets.push((outlet.stage(), outlet.port()));
  }

  /// Finalizes a graph with open exposed ports; every unexposed port must be wired
  /// (`Graph.scala:1711-1745`).
  pub fn build_partial(mut self) -> Result<PartialGraph, GraphWiringError> {
    self.finalize()?;
    Ok(PartialGraph {
      nodes: self.nodes,
      edges: self.edges,
      exposed_inlets: self.exposed_inlets,
      exposed_outlets: self.exposed_outlets,
    })
  }

  /// Finalizes a closed graph and returns its stages and connections (`ClosedShape`).
  pub fn build_parts(mut self) -> Result<(Vec<StageLogic>, Vec<Connection>), GraphWiringError> {
    if !self.exposed_inlets.is_empty() || !self.exposed_outlets.is_empty() {
      self.status = self.status.finalize(false);
      return Err(GraphWiringError::UnwiredPort);
    }
    self.finalize()?;
    let mut ins: Vec<Vec<usize>> = self.nodes.iter().map(|node| vec![0; node.inlet_count()]).collect();
    let mut outs: Vec<Vec<usize>> = self.nodes.iter().map(|node| vec![0; node.outlet_count()]).collect();
    let mut connections = Vec::with_capacity(self.edges.len());
    for (conn_id, edge) in self.edges.iter().enumerate() {
      outs[edge.from_stage][edge.from_port] = conn_id;
      ins[edge.to_stage][edge.to_port] = conn_id;
      connections.push(Connection::new(Some((edge.from_stage, edge.from_port)), Some((edge.to_stage, edge.to_port))));
    }
    let stages = self
      .nodes
      .into_iter()
      .zip(ins.into_iter().zip(outs))
      .map(|(node, (node_ins, node_outs))| node.into_logic(node_ins, node_outs))
      .collect();
    Ok((stages, connections))
  }

  /// Finalizes a closed graph into a [`GraphInterpreter`] (`RunnableGraph.fromGraph`).
  pub fn build(self) -> Result<GraphInterpreter, GraphWiringError> {
    let (stages, connections) = self.build_parts()?;
    Ok(GraphInterpreter::new(stages, connections))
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
