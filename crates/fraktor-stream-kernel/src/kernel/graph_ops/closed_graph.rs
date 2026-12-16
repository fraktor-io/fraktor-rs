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

//! Reusable closed GraphDSL blueprint (`RunnableGraph.fromGraph`, `ClosedShape`).

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::{any::Any, marker::PhantomData, mem};

use super::{
  graph_edge::GraphEdge,
  mat_op::{AnyMat, MatOp},
  stage_node::StageNode,
};
use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  stage::{MaterializationEnv, StageLogic},
  traversal::NotUsed,
};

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

  /// Materializes this graph in `env`, creating fresh stage logic and executing every recorded
  /// materialized-value operation in embedding order.
  ///
  /// If any stage creation returns `Err`, all stage logic and materialized values created so far
  /// are dropped immediately and the error is returned.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if any stage fails to materialize or if an internal slot invariant is
  /// violated.
  pub fn materialize(&self, env: &MaterializationEnv) -> Result<(GraphInterpreter, M), StreamError> {
    let mut ins: Vec<Vec<usize>> = self.nodes.iter().map(|node| vec![0; node.inlet_count()]).collect();
    let mut outs: Vec<Vec<usize>> = self.nodes.iter().map(|node| vec![0; node.outlet_count()]).collect();
    let mut connections = Vec::with_capacity(self.edges.len());
    for (conn_id, edge) in self.edges.iter().enumerate() {
      outs[edge.from_stage][edge.from_port] = conn_id;
      ins[edge.to_stage][edge.to_port] = conn_id;
      connections.push(Connection::new(Some((edge.from_stage, edge.from_port)), Some((edge.to_stage, edge.to_port))));
    }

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
    Ok((GraphInterpreter::new(stages, connections), *root))
  }
}
