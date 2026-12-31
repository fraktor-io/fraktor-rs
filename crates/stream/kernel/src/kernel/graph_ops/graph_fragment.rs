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

use alloc::{boxed::Box, string::String};
use core::{any::Any, mem};

use fraktor_stream_domain::graph_ops::GraphWiringError;

use super::{GraphDsl, GraphStage, Mat, PartialGraph, StageRef};
use crate::kernel::{attributes::Attributes, shape::Shape, sync::Arc, traversal::IslandTag};

#[cfg(test)]
#[path = "graph_fragment_test.rs"]
mod tests;

/// A reusable graph blueprint with typed open ports `S` and deferred materialized value `M`.
///
/// Two fragments are equal when one is a clone of the other, as two references to one graph are in
/// Pekko. A method that changes the fragment returns one that differs from it.
pub struct GraphFragment<S, M> {
  attributes: Attributes,
  partial: Result<PartialGraph<S, M>, GraphWiringError>,
  instance: Arc<()>,
  /// Creates the materialized value of the identity flow. Only `BidiFlow::identity` sets it.
  identity: Option<fn() -> M>,
  /// Whether this is the graph of `Source.empty`. Only `EmptySource::graph` sets it.
  empty_source: bool,
  /// Whether this fragment is a bare `TypePreservingFanOut` stage (`TypePreservingFanOut.scala:44`).
  type_preserving_fan_out: bool,
  /// The [`StageRef`] of [`from_stage`](Self::from_stage), as long as this fragment holds that stage and nothing
  /// else. Attributes and an island around the stage leave it here.
  stage: Option<Arc<dyn Any + Send + Sync>>,
}

impl<S: Shape, M> Clone for GraphFragment<S, M> {
  fn clone(&self) -> Self {
    Self {
      attributes: self.attributes.clone(),
      partial: self.partial.clone(),
      instance: self.instance.clone(),
      identity: self.identity,
      empty_source: self.empty_source,
      type_preserving_fan_out: self.type_preserving_fan_out,
      stage: self.stage.clone(),
    }
  }
}

impl<S, M> PartialEq for GraphFragment<S, M> {
  /// `BidiFlow.identity` and `Source.empty` are single graphs in Pekko (`BidiFlow.scala:237-240`,
  /// `Source.scala:580-582`), so all identities are equal, and so are all empty sources.
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.instance, &other.instance)
      || (self.identity.is_some() && other.identity.is_some())
      || (self.empty_source && other.empty_source)
  }
}

impl<S, M> Eq for GraphFragment<S, M> {}

impl<S, M> GraphFragment<S, M> {
  fn from_parts(attributes: Attributes, partial: Result<PartialGraph<S, M>, GraphWiringError>) -> Self {
    Self {
      attributes,
      partial,
      instance: Arc::new(()),
      identity: None,
      empty_source: false,
      type_preserving_fan_out: false,
      stage: None,
    }
  }

  /// Marks this fragment as the identity flow, whose materialized value is `value()`.
  pub(super) fn into_identity(self, value: fn() -> M) -> Self {
    Self { identity: Some(value), ..self }
  }

  /// Returns what creates the materialized value of this fragment if it is the identity flow.
  pub(super) const fn identity_value(&self) -> Option<fn() -> M> {
    self.identity
  }

  /// Marks this fragment as the graph of `Source.empty`.
  pub(crate) fn into_empty_source(self) -> Self {
    Self { empty_source: true, ..self }
  }

  /// Returns whether this fragment is the graph of `Source.empty` itself, and not one made from it
  /// (`TraversalBuilder.isEmptySource`, `TraversalBuilder.scala:438-443`).
  pub(crate) const fn is_empty_source(&self) -> bool {
    self.empty_source
  }

  /// Returns whether this fragment is a bare [`GraphStage`] marked with
  /// [`GraphStage::is_type_preserving_fan_out`] (`TypePreservingFanOut.scala:44`).
  ///
  /// Wrapping the fragment (for example via [`with_attributes`](Self::with_attributes) or
  /// [`named`](Self::named)) clears this marker so single-sink `Sink::combine` routes through it.
  #[must_use]
  pub const fn is_type_preserving_fan_out(&self) -> bool {
    self.type_preserving_fan_out
  }

  /// Returns the stage of this fragment if it is a `G`, and the fragment holds nothing else and is no island
  /// of its own (`TraversalBuilder.getValuePresentedSource`, `TraversalBuilder.scala:417-430`).
  pub(crate) fn bare_stage<G: 'static>(&self) -> Option<StageRef<G>> {
    if self.attributes.is_async() {
      return None;
    }
    self.stage.as_ref()?.downcast_ref::<StageRef<G>>().cloned()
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
    Ok(Self::from_parts(Attributes::none(), Ok(partial)))
  }

  /// Runs `block` once to create a fragment, deferring any [`GraphWiringError`] until embedding.
  #[must_use]
  pub fn new(block: impl FnOnce(&mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError>) -> Self {
    Self::from_parts(Attributes::none(), PartialGraph::create(block))
  }

  /// Wraps an already built [`PartialGraph`], adopting its outer attributes.
  #[must_use]
  pub fn from_partial(mut partial: PartialGraph<S, M>) -> Self {
    let attributes = mem::take(&mut partial.attributes);
    Self::from_parts(attributes, Ok(partial))
  }

  /// Wraps a single [`GraphStage`] blueprint, preserving its materialized value `G::Mat` and
  /// adopting its [`GraphStage::initial_attributes`] (`GraphStage.scala:73-87`).
  #[must_use]
  pub fn from_stage<G: GraphStage<Shape = S, Mat = M>>(stage: impl Into<StageRef<G>>) -> Self {
    let stage_ref = stage.into();
    let initial = stage_ref.initial_attributes();
    let type_preserving_fan_out = stage_ref.is_type_preserving_fan_out();
    let stage: Box<dyn Any + Send + Sync> = Box::new(stage_ref.clone());
    let graph = Self::new(move |builder| Ok(builder.add_mat_raw::<G>(stage_ref, Attributes::none())));
    let graph = Self { stage: Some(Arc::from(stage)), ..graph }.with_attributes(initial);
    Self { type_preserving_fan_out, ..graph }
  }

  /// Embeds this fragment into `builder` with no additional inherited attributes.
  ///
  /// # Errors
  ///
  /// Returns the [`GraphWiringError`] with which this fragment failed to build. `builder` stays as it was.
  pub fn add_to(&self, builder: &mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError> {
    self.add_with_attributes(builder, &Attributes::none())
  }

  /// Embeds this fragment into `builder` under `inherited` attributes.
  ///
  /// # Errors
  ///
  /// Returns the [`GraphWiringError`] with which this fragment failed to build. `builder` stays as it was.
  pub fn add_with_attributes(
    &self,
    builder: &mut GraphDsl,
    inherited: &Attributes,
  ) -> Result<(S, Mat<M>), GraphWiringError> {
    let combined = inherited.and(&self.attributes);
    let partial = self.partial.as_ref().map_err(|error| *error)?;
    Ok(builder.add_partial_with_attributes(partial, &combined))
  }

  /// Returns the attributes declared on this fragment.
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this fragment's attributes. An island that they asked for stays (`TraversalBuilder.scala:478-481`).
  #[must_use]
  pub fn with_attributes(self, attributes: Attributes) -> Self {
    let island = attributes.is_async().then_some(IslandTag::GRAPH_STAGE);
    self.decorated(attributes, island)
  }

  /// Puts this fragment into an island of its own, unless it has one already: the first `tag` stays
  /// (`TraversalBuilder.makeIsland`, `TraversalBuilder.scala:549-552`).
  #[must_use]
  pub fn make_island(mut self, tag: IslandTag) -> Self {
    let attributes = mem::take(&mut self.attributes);
    self.decorated(attributes, Some(tag))
  }

  /// This fragment as another one, with `attributes` and in the `island`.
  fn decorated(self, attributes: Attributes, island: Option<IslandTag>) -> Self {
    let mut partial = self.partial;
    if let (Ok(graph), Some(tag)) = (&mut partial, island) {
      graph.traversal.make_island(tag);
    }
    Self { stage: self.stage, ..Self::from_parts(attributes, partial) }
  }

  /// Appends attributes to this fragment.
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
    GraphFragment::from_parts(self.attributes, self.partial.map(|graph| graph.map_materialized_value(map)))
  }

  pub(crate) fn map_shape<T: Shape>(self, map: impl FnOnce(S) -> T) -> GraphFragment<T, M> {
    GraphFragment::from_parts(self.attributes, self.partial.map(|graph| graph.map_shape(map)))
  }

  /// Returns this same fragment if `GraphFragment<T, N>` is its type under other type parameters.
  pub(super) fn same_as<T: Shape + 'static, N: 'static>(&self) -> Option<GraphFragment<T, N>>
  where
    S: 'static,
  {
    (self as &dyn Any).downcast_ref::<GraphFragment<T, N>>().cloned()
  }
}
