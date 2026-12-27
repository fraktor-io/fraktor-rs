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

use fraktor_stream_kernel_domain::graph_ops::GraphWiringError;

use super::GraphDsl;
use crate::kernel::{
  attributes::Attributes,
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
