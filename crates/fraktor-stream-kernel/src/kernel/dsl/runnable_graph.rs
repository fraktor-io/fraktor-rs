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

//! Closed stream graph ready for materialization (`RunnableGraph`, `Graph.scala`).

use alloc::{boxed::Box, string::String};

use crate::kernel::{attributes::Attributes, materializer::StreamMaterializer};

type RunnerFn<Mat> = Box<dyn FnOnce(&StreamMaterializer, &Attributes) -> Mat>;

/// A closed stream blueprint that produces `Mat` when run with a [`StreamMaterializer`].
pub struct RunnableGraph<Mat> {
  attributes: Attributes,
  runner: RunnerFn<Mat>,
}

impl<Mat: 'static> RunnableGraph<Mat> {
  /// Wraps a materialization closure into a `RunnableGraph`.
  #[must_use]
  pub fn new(runner: impl FnOnce(&StreamMaterializer) -> Mat + 'static) -> Self {
    Self { attributes: Attributes::none(), runner: Box::new(move |mat, _attrs| runner(mat)) }
  }

  /// Wraps a materialization closure receiving effective [`Attributes`] into a `RunnableGraph`.
  #[must_use]
  pub fn with_attr_runner(
    attributes: Attributes,
    runner: impl FnOnce(&StreamMaterializer, &Attributes) -> Mat + 'static,
  ) -> Self {
    Self { attributes, runner: Box::new(runner) }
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
  pub fn map_materialized_value<Mat2: 'static>(self, f: impl FnOnce(Mat) -> Mat2 + 'static) -> RunnableGraph<Mat2> {
    let attributes = self.attributes;
    let runner = self.runner;
    RunnableGraph { attributes, runner: Box::new(move |mat, attrs| f(runner(mat, attrs))) }
  }

  /// Materializes and runs this graph, returning its materialized value `Mat`.
  #[must_use]
  pub fn run(self, materializer: &StreamMaterializer) -> Mat {
    let effective = materializer.default_attributes().and(&self.attributes);
    (self.runner)(materializer, &effective)
  }
}
