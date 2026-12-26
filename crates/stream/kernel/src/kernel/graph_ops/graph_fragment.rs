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

//! Reusable typed graph fragment composed over [`PartialGraph`](super::PartialGraph).

use alloc::string::String;
use core::mem;

use fraktor_stream_kernel_domain::graph_ops::GraphWiringError;

use super::{GraphDsl, GraphStage, Mat, PartialGraph, StageRef};
use crate::kernel::{attributes::Attributes, shape::Shape};

#[cfg(test)]
#[path = "graph_fragment_test.rs"]
mod tests;

/// A reusable graph blueprint with typed open ports `S` and deferred materialized value `M`.
pub struct GraphFragment<S, M> {
  attributes: Attributes,
  partial:    Result<PartialGraph<S, M>, GraphWiringError>,
}

impl<S: Shape, M> Clone for GraphFragment<S, M> {
  fn clone(&self) -> Self {
    Self { attributes: self.attributes.clone(), partial: self.partial.clone() }
  }
}

impl<S: Shape, M: Send + 'static> GraphFragment<S, M> {
  /// Runs `block` once to create a reusable fragment.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if `block` fails or leaves hidden unwired ports.
  pub fn create(
    block: impl FnOnce(&mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError>,
  ) -> Result<Self, GraphWiringError> {
    let partial = PartialGraph::create(block)?;
    Ok(Self { attributes: Attributes::none(), partial: Ok(partial) })
  }

  /// Runs `block` once to create a fragment, deferring any [`GraphWiringError`] until embedding.
  #[must_use]
  pub fn new(block: impl FnOnce(&mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError>) -> Self {
    Self { attributes: Attributes::none(), partial: PartialGraph::create(block) }
  }

  /// Wraps an already built [`PartialGraph`], adopting its outer attributes.
  #[must_use]
  pub fn from_partial(mut partial: PartialGraph<S, M>) -> Self {
    let attributes = mem::take(&mut partial.attributes);
    Self { attributes, partial: Ok(partial) }
  }

  /// Wraps a single [`GraphStage`] blueprint, preserving its materialized value `G::Mat` and
  /// adopting its [`GraphStage::initial_attributes`] (`GraphStage.scala:73-87`).
  #[must_use]
  pub fn from_stage<G: GraphStage<Shape = S, Mat = M>>(stage: impl Into<StageRef<G>>) -> Self {
    let stage_ref = stage.into();
    let initial = stage_ref.initial_attributes();
    Self::new(move |builder| Ok(builder.add_mat_raw::<G>(stage_ref, Attributes::none()))).with_attributes(initial)
  }

  /// Embeds this fragment into `builder` with no additional inherited attributes.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if `builder` was already rejected or this fragment failed to
  /// build.
  pub fn add_to(&self, builder: &mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError> {
    self.add_with_attributes(builder, &Attributes::none())
  }

  /// Embeds this fragment into `builder` under `inherited` attributes.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if `builder` was already rejected or this fragment failed to
  /// build.
  pub fn add_with_attributes(
    &self,
    builder: &mut GraphDsl,
    inherited: &Attributes,
  ) -> Result<(S, Mat<M>), GraphWiringError> {
    builder.status().ensure_building()?;
    let combined = inherited.and(&self.attributes);
    match &self.partial {
      | Ok(partial) => Ok(builder.add_partial_with_attributes(partial, &combined)),
      | Err(err) => {
        builder.reject();
        Err(*err)
      },
    }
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

  /// Adds the async-boundary attribute, placing this fragment into its own execution island when
  /// embedded into a [`GraphDsl`].
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Records a deferred transformation of the materialized value, executed fresh on every
  /// materialization.
  #[must_use]
  pub fn map_materialized_value<N: Send + 'static>(
    self,
    map: impl Fn(M) -> N + Send + Sync + 'static,
  ) -> GraphFragment<S, N> {
    let Self { attributes, partial } = self;
    GraphFragment { attributes, partial: partial.map(|graph| graph.map_materialized_value(map)) }
  }

  pub(crate) fn map_shape<T: Shape>(self, map: impl FnOnce(S) -> T) -> GraphFragment<T, M> {
    let Self { attributes, partial } = self;
    GraphFragment { attributes, partial: partial.map(|graph| graph.map_shape(map)) }
  }
}
