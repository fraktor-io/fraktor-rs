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

//! Reusable closed GraphDSL blueprint (`RunnableGraph.fromGraph`, `ClosedShape`,
//! `PhasedFusingActorMaterializer.scala:573-576,795-827`).

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec, vec::Vec};
use core::{any::Any, marker::PhantomData, mem};

use super::{
  graph_edge::GraphEdge,
  island_graph::IslandGraph,
  island_input_boundary::IslandInputBoundary,
  island_output_boundary::IslandOutputBoundary,
  mat_op::{AnyMat, MatOp},
  stage_node::StageNode,
};
use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute, InputBufferAttribute},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  stage::{MaterializationEnv, StageLogic},
  traversal::NotUsed,
};

const DEFAULT_INPUT_BUFFER_MAX: u32 = 16;

struct IslandLayout {
  island_count: usize,
  stage_islands: Vec<usize>,
  local_indices: Vec<usize>,
  island_user_counts: Vec<usize>,
}

/// A finalized closed graph blueprint that can be materialized any number of times with
/// independent stage state and materialized values.
pub struct ClosedGraph<M> {
  nodes: Vec<StageNode>,
  edges: Vec<GraphEdge>,
  ops: Vec<MatOp>,
  slot_count: usize,
  root_slot: usize,
  attributes: Attributes,
  root_attributes: Attributes,
  _mat: PhantomData<fn(M) -> M>,
}

impl<M> Clone for ClosedGraph<M> {
  fn clone(&self) -> Self {
    Self {
      nodes: self.nodes.clone(),
      edges: self.edges.clone(),
      ops: self.ops.clone(),
      slot_count: self.slot_count,
      root_slot: self.root_slot,
      attributes: self.attributes.clone(),
      root_attributes: self.root_attributes.clone(),
      _mat: PhantomData,
    }
  }
}

impl<M: Send + 'static> ClosedGraph<M> {
  pub(crate) const fn new(
    nodes: Vec<StageNode>,
    edges: Vec<GraphEdge>,
    ops: Vec<MatOp>,
    slot_count: usize,
    root_slot: usize,
    root_attributes: Attributes,
  ) -> Self {
    Self {
      nodes,
      edges,
      ops,
      slot_count,
      root_slot,
      attributes: Attributes::none(),
      root_attributes,
      _mat: PhantomData,
    }
  }

  /// Returns the outer attributes declared on this closed graph.
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this closed graph's outer attributes.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = attributes;
    self
  }

  /// Appends outer `attributes` to this closed graph.
  #[must_use]
  pub fn add_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Adds a name attribute to this closed graph.
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Adds an async-boundary attribute to this closed graph.
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Returns the number of stages in this closed graph.
  #[must_use]
  pub fn stage_count(&self) -> usize {
    self.nodes.len()
  }

  /// Returns the dispatcher declared on this closed graph's top-level attributes, if any.
  ///
  /// Pekko merges the top-level graph's own attributes over the materializer defaults for the root
  /// island (`PhasedFusingActorMaterializer.scala:495-512`), while inner stage or nested-fragment
  /// scopes never move it. Outer attributes attached directly on [`ClosedGraph`] are stacked over
  /// the root fragment attributes captured by [`GraphDsl`](super::GraphDsl), and one most-specific
  /// lookup over that stack resolves the dispatcher, so outer attributes take precedence and
  /// stacked dispatcher attributes (`with_attributes` + `add_attributes`) keep their order.
  pub(crate) fn island_dispatcher(&self) -> Option<DispatcherAttribute> {
    self.root_attributes.and(&self.attributes).get::<DispatcherAttribute>().cloned()
  }

  /// Returns the number of distinct non-empty execution islands in this closed graph.
  #[must_use]
  pub fn island_count(&self) -> usize {
    self.island_layout().island_count
  }

  /// Returns the number of edges crossing between distinct execution islands.
  #[must_use]
  pub fn cross_island_edge_count(&self) -> usize {
    let layout = self.island_layout();
    self.edges.iter().filter(|e| layout.stage_islands[e.from_stage] != layout.stage_islands[e.to_stage]).count()
  }

  /// Returns the normalized island index (`0..island_count()`) owning `stage`, if present.
  #[must_use]
  pub fn stage_island(&self, stage: usize) -> Option<usize> {
    self.island_layout().stage_islands.get(stage).copied()
  }
  /// Materializes this graph in `env`, creating fresh stage logic and executing every recorded
  /// materialized-value operation in embedding order.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if the graph spans multiple async islands (use
  /// [`materialize_islands`](Self::materialize_islands)), if any stage fails to materialize, or if
  /// an internal slot invariant is violated.
  pub fn materialize(&self, env: &MaterializationEnv) -> Result<(GraphInterpreter, M), StreamError> {
    if self.island_count() > 1 {
      return Err(StreamError::from_message("ClosedGraph spans multiple async islands; use materialize_islands"));
    }
    let (islands, root) = self.materialize_islands(env)?;
    Ok((islands.into_single().unwrap_or_else(|| GraphInterpreter::new(Vec::new(), Vec::new())), root))
  }

  /// Materializes this graph in `env`, splitting async boundaries into independent
  /// [`GraphInterpreter`] islands connected by batching async boundary stages
  /// (`PhasedFusingActorMaterializer.scala:573-576,795-827`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if any stage fails to materialize or if an internal slot invariant is
  /// violated.
  pub fn materialize_islands(&self, env: &MaterializationEnv) -> Result<(IslandGraph, M), StreamError> {
    let layout = self.island_layout();
    let mut ins: Vec<Vec<usize>> = self.nodes.iter().map(|n| vec![0; n.inlet_count()]).collect();
    let mut outs: Vec<Vec<usize>> = self.nodes.iter().map(|n| vec![0; n.outlet_count()]).collect();
    let mut island_conns: Vec<Vec<Connection>> = (0..layout.island_count).map(|_| Vec::new()).collect();
    let mut boundaries: Vec<Vec<StageLogic>> = (0..layout.island_count).map(|_| Vec::new()).collect();
    let mut cross_edges = 0usize;
    for edge in &self.edges {
      let (fi, ti) = (layout.stage_islands[edge.from_stage], layout.stage_islands[edge.to_stage]);
      let (lf, lt) = (layout.local_indices[edge.from_stage], layout.local_indices[edge.to_stage]);
      if fi == ti {
        let cid = island_conns[fi].len();
        (outs[edge.from_stage][edge.from_port], ins[edge.to_stage][edge.to_port]) = (cid, cid);
        island_conns[fi].push(Connection::new(Some((lf, edge.from_port)), Some((lt, edge.to_port))));
      } else {
        cross_edges += 1;
        let (out_stage, out_cid) = (layout.island_user_counts[fi] + boundaries[fi].len(), island_conns[fi].len());
        outs[edge.from_stage][edge.from_port] = out_cid;
        island_conns[fi].push(Connection::new(Some((lf, edge.from_port)), Some((out_stage, 0))));
        let (in_stage, in_cid) = (layout.island_user_counts[ti] + boundaries[ti].len(), island_conns[ti].len());
        ins[edge.to_stage][edge.to_port] = in_cid;
        island_conns[ti].push(Connection::new(Some((in_stage, 0)), Some((lt, edge.to_port))));
        let defaults = env.defaults().map_or_else(Attributes::none, Clone::clone);
        let cap = defaults
          .and(&self.attributes)
          .and(self.nodes[edge.to_stage].attributes())
          .get::<InputBufferAttribute>()
          .map_or(DEFAULT_INPUT_BUFFER_MAX, InputBufferAttribute::max);
        let (out_h, out_logic, to_up) = IslandOutputBoundary::build(out_cid);
        let (in_h, in_logic, to_down) = IslandInputBoundary::build(in_cid, cap);
        out_h.connect_downstream(to_down);
        in_h.connect_upstream(to_up);
        boundaries[fi].push(out_logic);
        boundaries[ti].push(in_logic);
      }
    }
    let (stage_slots, root) = self.materialize_stages(&mut ins, &mut outs, env)?;
    let mut user_stages: Vec<Vec<StageLogic>> =
      layout.island_user_counts.iter().map(|&c| Vec::with_capacity(c)).collect();
    for (idx, logic) in stage_slots.into_iter().enumerate() {
      user_stages[layout.stage_islands[idx]].push(logic);
    }
    let interpreters = user_stages
      .into_iter()
      .zip(boundaries)
      .zip(island_conns)
      .map(|((mut s, b), c)| {
        s.extend(b);
        GraphInterpreter::new(s, c)
      })
      .collect();
    Ok((IslandGraph::new(interpreters, cross_edges), root))
  }

  fn island_layout(&self) -> IslandLayout {
    let mut raw_to_dense: BTreeMap<usize, usize> = BTreeMap::new();
    for node in &self.nodes {
      raw_to_dense.entry(node.island_id()).or_insert(0);
    }
    for (dense, val) in raw_to_dense.values_mut().enumerate() {
      *val = dense;
    }
    let mut island_user_counts = vec![0usize; raw_to_dense.len()];
    let (mut stage_islands, mut local_indices) =
      (Vec::with_capacity(self.nodes.len()), Vec::with_capacity(self.nodes.len()));
    for node in &self.nodes {
      let island = raw_to_dense[&node.island_id()];
      local_indices.push(island_user_counts[island]);
      island_user_counts[island] += 1;
      stage_islands.push(island);
    }
    IslandLayout { island_count: raw_to_dense.len(), stage_islands, local_indices, island_user_counts }
  }

  fn materialize_stages(
    &self,
    ins: &mut [Vec<usize>],
    outs: &mut [Vec<usize>],
    env: &MaterializationEnv,
  ) -> Result<(Vec<StageLogic>, M), StreamError> {
    let mut stage_slots: Vec<Option<StageLogic>> = (0..self.nodes.len()).map(|_| None).collect();
    let mut mat_slots: Vec<Option<AnyMat>> = (0..self.slot_count).map(|_| None).collect();

    for op in &self.ops {
      match op {
        | MatOp::Create { node, slot } => {
          let node_ins = mem::take(&mut ins[*node]);
          let node_outs = mem::take(&mut outs[*node]);
          let (logic, mat) =
            self.nodes[*node].create_logic_and_materialized_value(node_ins, node_outs, &self.attributes, env)?;
          stage_slots[*node] = Some(logic);
          mat_slots[*slot] = Some(mat);
        },
        | MatOp::Map { from, to, f } => {
          let input = mat_slots[*from]
            .take()
            .ok_or_else(|| StreamError::from_message("missing materialized value slot for map"))?;
          mat_slots[*to] = Some(f(input)?);
        },
        | MatOp::Combine { left, right, to, f } => {
          let l = mat_slots[*left]
            .take()
            .ok_or_else(|| StreamError::from_message("missing left materialized value slot for combine"))?;
          let r = mat_slots[*right]
            .take()
            .ok_or_else(|| StreamError::from_message("missing right materialized value slot for combine"))?;
          mat_slots[*to] = Some(f(l, r)?);
        },
        | MatOp::Discard { slot } => {
          drop(mat_slots[*slot].take());
        },
        | MatOp::NotUsed { slot } => {
          mat_slots[*slot] = Some(Box::new(NotUsed) as AnyMat);
        },
      }
    }

    let mut stages = Vec::with_capacity(self.nodes.len());
    for slot in stage_slots {
      let logic = slot.ok_or_else(|| StreamError::from_message("missing stage logic during materialization"))?;
      stages.push(logic);
    }

    let root_any: Box<dyn Any + Send> =
      mat_slots[self.root_slot].take().ok_or_else(|| StreamError::from_message("missing root materialized value"))?;
    let root = root_any.downcast::<M>().map_err(|_| StreamError::from_message("materialized value type mismatch"))?;
    Ok((stages, *root))
  }
}
