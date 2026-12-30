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

//! Chained port operations of `~>` (`Graph.scala:1930-1960`).

use core::error::Error;

use fraktor_stream_domain::graph_ops::GraphWiringError;

use super::{GraphDsl, TypedFlow};
use crate::kernel::{
  attributes::Attributes,
  operators::{flatten::MapConcatStage, windowing::LimitWeightedStage, TakeWhileStage, TypedFlowStage},
  shape::{FlowShape, Inlet, Outlet, UniformFanInShape},
};

/// Pending wiring that starts at an outlet, created by [`GraphDsl::from`].
pub struct PortOps<'a, T> {
  builder: &'a mut GraphDsl,
  outlet: Outlet<T>,
}

impl<'a, T> PortOps<'a, T> {
  pub(crate) fn new(builder: &'a mut GraphDsl, outlet: Outlet<T>) -> Self {
    Self { builder, outlet }
  }

  /// Wires the outlet to `inlet` (`~>`).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn to(self, inlet: Inlet<T>) -> Result<(), GraphWiringError> {
    self.builder.connect(self.outlet, inlet)
  }

  /// Wires the outlet through a flow and continues at its output.
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn via<O>(self, flow: &FlowShape<T, O>) -> Result<PortOps<'a, O>, GraphWiringError> {
    self.builder.connect(self.outlet, flow.inlet())?;
    Ok(PortOps::new(self.builder, flow.outlet()))
  }

  /// Wires the outlet to the lowest free inlet of `junction` (`~>` on a fan-in shape).
  ///
  /// # Errors
  /// Returns a wiring error if no inlet is free or the outlet cannot connect to it.
  pub fn to_fan_in(self, junction: &UniformFanInShape<T>) -> Result<Inlet<T>, GraphWiringError> {
    self.builder.connect_to_fan_in(self.outlet, junction)
  }

  /// Rejects attributes on chained port operations (`Graph.scala:1944-1951`).
  ///
  /// # Errors
  /// Always returns `GraphWiringError::PortOpsAttributes`.
  pub fn with_attributes(self, _attributes: Attributes) -> Result<Self, GraphWiringError> {
    Err(GraphWiringError::PortOpsAttributes)
  }
}

impl<'a, T: Send + 'static> PortOps<'a, T> {
  /// Adds a `takeWhile` stage, wires the outlet to it, and continues at its output: elements pass
  /// while `p` holds, and the first one that it refuses ends the stream and passes only if
  /// `inclusive` (`FlowOps.takeWhile`, `Flow.scala:1689-1731`, through `Graph.scala:1930-1960`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn take_while(
    self,
    p: impl Fn(&T) -> bool + Send + Sync + 'static,
    inclusive: bool,
  ) -> Result<PortOps<'a, T>, GraphWiringError> {
    let flow = self.builder.add(TypedFlow::new(TakeWhileStage::new(p, inclusive)));
    self.via(&flow)
  }

  /// Does what [`take_while`](Self::take_while) does, up to and including the first element that
  /// satisfies `p` (`FlowOps.takeUntil`, `Flow.scala:1708`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn take_until(self, p: impl Fn(&T) -> bool + Send + Sync + 'static) -> Result<PortOps<'a, T>, GraphWiringError> {
    self.take_while(move |element| !p(element), true)
  }

  /// Emits every element of the collection that `f` makes of an element (`mapConcat`, `Flow.scala:1159`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn map_concat<O: Send + 'static, It>(
    self,
    f: impl Fn(T) -> It + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    It: IntoIterator<Item = O> + 'static,
    It::IntoIter: Send + 'static,
  {
    self.through(MapConcatStage::new(f))
  }

  /// Like [`map_concat`](Self::map_concat); an `Err` of `f` or of its iterator goes to the supervision
  /// strategy as a thrown exception does.
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn try_map_concat<O: Send + 'static, It, E>(
    self,
    f: impl Fn(T) -> Result<It, E> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    It: IntoIterator<Item = Result<O, E>> + 'static,
    It::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    self.through(MapConcatStage::try_new(f))
  }

  /// Fails the stream when more than `max` elements arrive (`limit`, `Flow.scala:1927`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn limit(self, max: i64) -> Result<Self, GraphWiringError> {
    self.limit_weighted(max, |_| 1)
  }

  /// Fails the stream when the costs `cost(element)` add up to more than `max` (`limitWeighted`,
  /// `Flow.scala:1953`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn limit_weighted(
    self,
    max: i64,
    cost: impl Fn(&T) -> i64 + Send + Sync + 'static,
  ) -> Result<Self, GraphWiringError> {
    self.through(LimitWeightedStage::new(max, cost))
  }

  /// Like [`limit_weighted`](Self::limit_weighted); an `Err` of `cost` goes to the supervision strategy as
  /// a thrown exception does.
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn try_limit_weighted<E>(
    self,
    max: i64,
    cost: impl Fn(&T) -> Result<i64, E> + Send + Sync + 'static,
  ) -> Result<Self, GraphWiringError>
  where
    E: Error + Send + Sync + 'static,
  {
    self.through(LimitWeightedStage::try_new(max, cost))
  }

  fn through<S: TypedFlowStage<In = T>>(self, stage: S) -> Result<PortOps<'a, S::Out>, GraphWiringError> {
    let flow = self.builder.add(TypedFlow::new(stage));
    self.via(&flow)
  }
}
