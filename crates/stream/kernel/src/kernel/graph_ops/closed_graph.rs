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

use alloc::{string::String, vec::Vec};
use core::marker::PhantomData;

use super::island_graph::IslandGraph;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::GraphInterpreter,
  stage::MaterializationEnv,
  traversal::{MatValue, MaterializedTraversal, Traversal, TraversalWiring},
};

/// A finalized closed graph blueprint that can be materialized any number of times with
/// independent stage state and materialized values.
pub struct ClosedGraph<M> {
  traversal: Traversal,
  stage_count: usize,
  attributes: Attributes,
  root_attributes: Attributes,
  _mat: PhantomData<fn(M) -> M>,
}

impl<M> Clone for ClosedGraph<M> {
  fn clone(&self) -> Self {
    Self {
      traversal: self.traversal.clone(),
      stage_count: self.stage_count,
      attributes: self.attributes.clone(),
      root_attributes: self.root_attributes.clone(),
      _mat: PhantomData,
    }
  }
}

impl<M: Send + 'static> ClosedGraph<M> {
  pub(crate) const fn new(traversal: Traversal, stage_count: usize, root_attributes: Attributes) -> Self {
    Self { traversal, stage_count, attributes: Attributes::none(), root_attributes, _mat: PhantomData }
  }

  /// Returns the traversal that materializes this graph (`traversalBuilder.traversal`).
  #[must_use]
  pub const fn traversal(&self) -> &Traversal {
    &self.traversal
  }

  /// Returns the attributes of the only top-level part of this graph, which its default island has too.
  pub(crate) const fn root_attributes(&self) -> &Attributes {
    &self.root_attributes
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

  /// Transforms the materialized value on every materialization.
  pub(crate) fn map_materialized_value<N: Send + 'static>(
    self,
    map: impl Fn(M) -> N + Send + Sync + 'static,
  ) -> ClosedGraph<N> {
    ClosedGraph {
      traversal: self.traversal.with_transform(move |value| Ok(MatValue::new(map(Self::typed(value)?)))),
      stage_count: self.stage_count,
      attributes: self.attributes,
      root_attributes: self.root_attributes,
      _mat: PhantomData,
    }
  }

  /// Returns the number of stages in this closed graph.
  #[must_use]
  pub fn stage_count(&self) -> usize {
    self.stage_count
  }

  /// Returns the number of distinct non-empty execution islands in this closed graph.
  #[must_use]
  pub fn island_count(&self) -> usize {
    if self.stage_count == 0 {
      return 0;
    }
    TraversalWiring::of(&self.traversal).map_or(0, |wiring| wiring.islands.len())
  }

  /// Returns the number of edges crossing between distinct execution islands.
  #[must_use]
  pub fn cross_island_edge_count(&self) -> usize {
    TraversalWiring::of(&self.traversal).map_or(0, |wiring| wiring.cross_island_wire_count())
  }

  /// Returns the normalized island index (`0..island_count()`) owning `stage`, if present.
  #[must_use]
  pub fn stage_island(&self, stage: usize) -> Option<usize> {
    TraversalWiring::of(&self.traversal).ok()?.atomics.get(stage).and_then(|atomic| atomic.island)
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
    let run = MaterializedTraversal::run(&self.traversal, &self.attributes, &self.root_attributes, env, None)?;
    let value = match Self::typed(run.value) {
      | Ok(value) => value,
      | Err(err) => {
        run.subscriptions.abort(&err);
        for island in run.islands {
          island.abandon(&err);
        }
        return Err(err);
      },
    };
    let skip = usize::from(run.empty_default_island);
    let interpreters: Vec<GraphInterpreter> =
      run.islands.into_iter().skip(skip).map(|island| island.interpreter).collect();
    run.subscriptions.commit();
    Ok((IslandGraph::new(interpreters, run.cross_island_wire_count), value))
  }

  /// Gives the materialized value of this graph its type.
  pub(crate) fn typed(value: MatValue) -> Result<M, StreamError> {
    value.downcast::<M>().map_err(|_| StreamError::from_message("materialized value type mismatch"))
  }
}
