// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A typed graph that can be composed before it is installed in a builder.

use alloc::{boxed::Box, string::String};

use fraktor_stream_kernel_domain::graph_ops::GraphWiringError;

use super::{GraphDsl, GraphStage};
use crate::kernel::attributes::Attributes;

#[cfg(test)]
#[path = "graph_fragment_test.rs"]
mod tests;

type AddGraph<S, M> = Box<dyn FnOnce(&mut GraphDsl, &Attributes) -> Result<(S, M), GraphWiringError>>;

/// A one-shot graph blueprint with typed open ports `S` and materialized value `M`.
pub struct GraphFragment<S, M> {
  attributes: Attributes,
  add: AddGraph<S, M>,
}

impl<S: 'static, M: 'static> GraphFragment<S, M> {
  /// Creates a fragment from a graph builder function.
  ///
  /// The function returns this fragment's open ports and its materialized value.
  #[must_use]
  pub fn new(add: impl FnOnce(&mut GraphDsl, &Attributes) -> Result<(S, M), GraphWiringError> + 'static) -> Self {
    Self { attributes: Attributes::none(), add: Box::new(add) }
  }

  /// Installs this graph once and returns its shape and materialized value.
  ///
  /// The graph inherits no attributes. Inside the builder function of an enclosing fragment, call
  /// [`GraphFragment::add_with_attributes`] instead so that the enclosing attributes are kept.
  pub fn add_to(self, builder: &mut GraphDsl) -> Result<(S, M), GraphWiringError> {
    self.add_with_attributes(builder, &Attributes::none())
  }

  /// Installs this graph once under attributes inherited from an enclosing fragment.
  ///
  /// A fragment built with [`GraphFragment::new`] passes the attributes it receives here so that
  /// nested fragments inherit them.
  pub fn add_with_attributes(self, builder: &mut GraphDsl, inherited: &Attributes) -> Result<(S, M), GraphWiringError> {
    builder.status().ensure_building()?;
    let result = (self.add)(builder, &inherited.and(&self.attributes));
    if result.is_err() {
      builder.reject();
    }
    result
  }

  /// Returns the attributes declared on this fragment.
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this fragment's attributes.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = attributes;
    self
  }

  /// Appends attributes to this fragment.
  #[must_use]
  pub fn add_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Adds a name attribute.
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Adds the async-boundary attribute.
  ///
  /// Linear stages see the attribute, but a graph built with [`GraphDsl`] runs in one interpreter,
  /// so the attribute does not split it into islands.
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Transforms the value produced when the fragment is installed.
  #[must_use]
  pub fn map_materialized_value<N: 'static>(self, map: impl FnOnce(M) -> N + 'static) -> GraphFragment<S, N> {
    self.map_result(move |shape, value| (shape, map(value)))
  }

  pub(crate) fn map_result<T: 'static, N: 'static>(
    self,
    map: impl FnOnce(S, M) -> (T, N) + 'static,
  ) -> GraphFragment<T, N> {
    let Self { attributes, add } = self;
    GraphFragment { attributes, add: Box::new(move |builder, attrs| add(builder, attrs).map(|(s, m)| map(s, m))) }
  }
}

impl<S: 'static> GraphFragment<S, ()> {
  /// Wraps a single GraphDSL stage.
  ///
  /// [`GraphStage::create_logic`] takes no attributes, so the fragment's attributes do not reach
  /// the stage.
  #[must_use]
  pub fn from_stage<G: GraphStage<Shape = S>>(stage: G) -> Self {
    Self::new(move |builder, _attributes| Ok((builder.add(stage), ())))
  }
}
