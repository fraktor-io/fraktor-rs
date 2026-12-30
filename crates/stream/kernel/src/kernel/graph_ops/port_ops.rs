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

use fraktor_stream_domain::graph_ops::GraphWiringError;

use super::{GraphDsl, TypedFlow};
use crate::kernel::{
  attributes::Attributes,
  operators::TakeWhileStage,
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
}
