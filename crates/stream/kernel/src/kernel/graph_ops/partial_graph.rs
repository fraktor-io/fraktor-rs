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

//! Reusable partial graph with typed open shape and deferred materialized value
//! (`GraphDSL.create` returning a non-closed shape).

use alloc::{string::String, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::GraphWiringError;

use super::{stage_node::StageNode, GraphDsl, Mat};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::Shape,
  traversal::{IslandTag, MatValue, TraversalBuilder},
};

/// A finalized reusable graph blueprint with typed open ports `S` and deferred materialized value
/// `M`.
pub struct PartialGraph<S, M> {
  pub(crate) nodes: Vec<StageNode>,
  /// Pushes the materialized value of this graph as the only one.
  pub(crate) traversal: TraversalBuilder,
  pub(crate) shape: S,
  pub(crate) attributes: Attributes,
  _mat: PhantomData<fn(M) -> M>,
}

impl<S: Shape, M> Clone for PartialGraph<S, M> {
  fn clone(&self) -> Self {
    Self {
      nodes: self.nodes.clone(),
      traversal: self.traversal.clone(),
      shape: self.shape.reindex(0),
      attributes: self.attributes.clone(),
      _mat: PhantomData,
    }
  }
}

impl<S: Shape, M: Send + 'static> PartialGraph<S, M> {
  pub(crate) const fn new(nodes: Vec<StageNode>, traversal: TraversalBuilder, shape: S) -> Self {
    Self { nodes, traversal, shape, attributes: Attributes::none(), _mat: PhantomData }
  }

  /// Runs `block` once to construct an immutable, reusable [`PartialGraph`].
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if `block` fails or leaves hidden unwired ports.
  pub fn create(
    block: impl FnOnce(&mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError>,
  ) -> Result<Self, GraphWiringError> {
    let mut builder = GraphDsl::new();
    let (shape, root) = block(&mut builder)?;
    builder.build_partial(shape, root)
  }

  /// Returns the number of exposed inlets.
  #[must_use]
  pub fn inlet_count(&self) -> usize {
    self.shape.inlet_ports().len()
  }

  /// Returns the number of exposed outlets.
  #[must_use]
  pub fn outlet_count(&self) -> usize {
    self.shape.outlet_ports().len()
  }

  /// Returns the number of stages.
  #[must_use]
  pub fn stage_count(&self) -> usize {
    self.nodes.len()
  }

  /// Returns the attributes declared on this partial graph.
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this partial graph's attributes. An island that they asked for stays
  /// (`TraversalBuilder.scala:478-481`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    if attributes.is_async() {
      self.traversal.make_island(IslandTag::GRAPH_STAGE);
    }
    self.attributes = attributes;
    self
  }

  /// Appends `attributes` to this partial graph.
  #[must_use]
  pub fn add_attributes(self, attributes: Attributes) -> Self {
    let attributes = self.attributes.and(&attributes);
    self.with_attributes(attributes)
  }

  /// Adds a name attribute.
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Adds an async-boundary attribute.
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Transforms the shape without changing the underlying stages or materialized value.
  #[must_use]
  pub(crate) fn map_shape<T: Shape>(self, f: impl FnOnce(S) -> T) -> PartialGraph<T, M> {
    PartialGraph {
      nodes: self.nodes,
      traversal: self.traversal,
      shape: f(self.shape),
      attributes: self.attributes,
      _mat: PhantomData,
    }
  }

  /// Records a transformation of the materialized value, executed fresh on every materialization.
  #[must_use]
  pub fn map_materialized_value<N: Send + 'static>(
    mut self,
    f: impl Fn(M) -> N + Send + Sync + 'static,
  ) -> PartialGraph<S, N> {
    self.traversal.transform_mat(move |value| {
      let typed = value.downcast::<M>().map_err(|_| {
        StreamError::from_message("materialized value type mismatch in PartialGraph::map_materialized_value")
      })?;
      Ok(MatValue::new(f(typed)))
    });
    PartialGraph {
      nodes: self.nodes,
      traversal: self.traversal,
      shape: self.shape,
      attributes: self.attributes,
      _mat: PhantomData,
    }
  }
}
