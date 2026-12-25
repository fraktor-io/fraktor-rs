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

//! Reusable closed stream graph ready for materialization (`RunnableGraph`, `Flow.scala:778-842`).

use alloc::{format, string::String};

use fraktor_stream_kernel_domain::graph_ops::GraphWiringError;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{ClosedGraph, GraphDsl, Mat},
  materializer::StreamMaterializer,
};

/// A reusable closed stream blueprint that produces `M` each time a [`StreamMaterializer`] runs it on
/// the actors of its islands.
pub struct RunnableGraph<M> {
  attributes: Attributes,
  /// A composition error of the graph, which [`Self::run`] reports.
  graph: Result<ClosedGraph<M>, GraphWiringError>,
}

impl<M> Clone for RunnableGraph<M> {
  fn clone(&self) -> Self {
    Self { attributes: self.attributes.clone(), graph: self.graph.clone() }
  }
}

impl<M: Send + 'static> RunnableGraph<M> {
  /// Wraps a [`ClosedGraph`] and its attributes (`RunnableGraph.fromGraph`, `Flow.scala:784`).
  #[must_use]
  pub fn from_graph(graph: ClosedGraph<M>) -> Self {
    let attributes = graph.attributes().clone();
    Self { attributes, graph: Ok(graph) }
  }

  /// Closes the graph that `block` builds with the materialized value it returns.
  pub(crate) fn from_parts(block: impl FnOnce(&mut GraphDsl) -> Result<Mat<M>, GraphWiringError>) -> Self {
    let mut builder = GraphDsl::new();
    let graph = block(&mut builder).and_then(|mat| builder.build(mat));
    Self { attributes: Attributes::none(), graph }
  }

  /// Returns the graph-level [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this graph's attributes with `attributes` (`RunnableGraph.withAttributes`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = attributes;
    self
  }

  /// Combines `attributes` onto this graph (`RunnableGraph.addAttributes`).
  #[must_use]
  pub fn add_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`RunnableGraph.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Marks this graph with an [`AsyncBoundaryAttribute`](crate::kernel::attributes::AsyncBoundaryAttribute)
  /// (`RunnableGraph.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Transforms the materialized value produced by this graph (`RunnableGraph.mapMaterializedValue`).
  #[must_use]
  pub fn map_materialized_value<N: Send + 'static>(
    self,
    map: impl Fn(M) -> N + Send + Sync + 'static,
  ) -> RunnableGraph<N> {
    RunnableGraph { attributes: self.attributes, graph: self.graph.map(|graph| graph.map_materialized_value(map)) }
  }

  /// Runs each island of this graph on an actor of its own and returns a fresh materialized value.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when the graph is not composed correctly, when `materializer` has no
  /// [`StreamSupervisor`](crate::kernel::stage_actor::StreamSupervisor) or has shut down, or when a stage
  /// or an actor cannot be created.
  pub fn run(&self, materializer: &StreamMaterializer) -> Result<M, StreamError> {
    materializer.materialize_graph(&self.closed()?)
  }

  /// Puts the attributes of this graph beneath `outer`.
  pub(crate) fn under(mut self, outer: &Attributes) -> Self {
    self.attributes = outer.and(&self.attributes);
    self
  }

  pub(crate) fn closed(&self) -> Result<ClosedGraph<M>, StreamError> {
    let graph = self
      .graph
      .clone()
      .map_err(|error| StreamError::from_message(format!("the graph is not composed correctly: {error:?}")))?;
    Ok(graph.with_attributes(self.attributes.clone()))
  }
}
