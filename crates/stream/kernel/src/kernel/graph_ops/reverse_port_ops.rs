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

//! Chained port operations starting from an inlet (`Graph.scala:1962-1980`).

use fraktor_stream_kernel_domain::graph_ops::GraphWiringError;

use super::GraphDsl;
use crate::kernel::shape::{FlowShape, Inlet, Outlet, UniformFanOutShape};

/// Pending wiring that starts at an inlet, created by [`GraphDsl::to`].
pub struct ReversePortOps<'a, T> {
  builder: &'a mut GraphDsl,
  inlet: Inlet<T>,
}

impl<'a, T> ReversePortOps<'a, T> {
  pub(crate) const fn new(builder: &'a mut GraphDsl, inlet: Inlet<T>) -> Self {
    Self { builder, inlet }
  }

  /// Wires an outlet to the target inlet (`inlet <~ outlet`).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn from(self, outlet: Outlet<T>) -> Result<(), GraphWiringError> {
    self.builder.connect(outlet, self.inlet)
  }

  /// Wires a flow to the target inlet and continues at the flow's own inlet.
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn from_flow<I>(self, flow: &FlowShape<I, T>) -> Result<ReversePortOps<'a, I>, GraphWiringError> {
    self.builder.connect(flow.outlet(), self.inlet)?;
    Ok(ReversePortOps::new(self.builder, flow.inlet()))
  }

  /// Wires the lowest free outlet of the fan-out to the target inlet.
  ///
  /// # Errors
  /// Returns a wiring error if no outlet is free or the inlet cannot connect to it.
  pub fn from_fan_out(self, fan_out: &UniformFanOutShape<T>) -> Result<Outlet<T>, GraphWiringError> {
    self.builder.connect_from_fan_out(fan_out, self.inlet)
  }
}
