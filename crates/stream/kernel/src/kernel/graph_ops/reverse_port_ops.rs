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

//! Chained port operations starting from an inlet (`Graph.scala:1890-1931,1969-1975`).

use fraktor_stream_domain::graph_ops::GraphWiringError;

use super::GraphDsl;
use crate::kernel::shape::{FlowShape, Inlet, Outlet, UniformFanInShape, UniformFanOutShape};

/// Pending wiring that starts at an inlet, created by [`GraphDsl::to`].
///
/// Behind a fan-in shape without a free inlet there is no inlet to go on with. Every further arrow
/// fails then with the error that says so (`DisabledReversePortOps`, `Graph.scala:1973-1975`).
pub struct ReversePortOps<'a, T> {
  builder: &'a mut GraphDsl,
  inlet: Result<Inlet<T>, GraphWiringError>,
}

impl<'a, T> ReversePortOps<'a, T> {
  pub(crate) const fn new(builder: &'a mut GraphDsl, inlet: Inlet<T>) -> Self {
    Self { builder, inlet: Ok(inlet) }
  }

  /// Wires an outlet to the target inlet (`inlet <~ outlet`).
  ///
  /// # Errors
  /// Returns a wiring error if this arrow has no inlet, or if either port is unknown or already connected.
  pub fn from(self, outlet: Outlet<T>) -> Result<(), GraphWiringError> {
    self.builder.connect(outlet, self.inlet?)
  }

  /// Wires a flow to the target inlet and continues at the flow's own inlet.
  ///
  /// # Errors
  /// Returns a wiring error if this arrow has no inlet, or if either port is unknown or already connected.
  pub fn from_flow<I>(self, flow: &FlowShape<I, T>) -> Result<ReversePortOps<'a, I>, GraphWiringError> {
    self.builder.connect(flow.outlet(), self.inlet?)?;
    Ok(ReversePortOps::new(self.builder, flow.inlet()))
  }

  /// Wires the lowest free outlet of the fan-out to the target inlet.
  ///
  /// The search for the outlet comes first, as in `inlet <~ fanOut` (`Graph.scala:1902-1911`): a
  /// fan-out without a free outlet is reported even if this arrow has no inlet.
  ///
  /// # Errors
  /// Returns a wiring error if no outlet is free or the inlet cannot connect to it.
  pub fn from_fan_out<I>(self, fan_out: &UniformFanOutShape<I, T>) -> Result<Outlet<T>, GraphWiringError> {
    let outlet = self.builder.free_outlet(fan_out)?;
    self.builder.connect(outlet, self.inlet?).map(|()| outlet)
  }

  /// Wires the outlet of the fan-in to the target inlet and continues at the lowest free inlet of the
  /// fan-in (`inlet <~ fanIn`, `Graph.scala:1913-1919`).
  ///
  /// The outlet is wired even if the search for an inlet fails. Only the next arrow fails then, with
  /// [`GraphWiringError::NoFreeInlet`], or with [`GraphWiringError::UnknownPort`] if the shape names an
  /// inlet that the builder does not have.
  ///
  /// # Errors
  /// Returns a wiring error if this arrow has no inlet, or if either port is unknown or already connected.
  pub fn from_fan_in<I>(self, fan_in: &UniformFanInShape<I, T>) -> Result<ReversePortOps<'a, I>, GraphWiringError> {
    self.builder.connect(fan_in.outlet(), self.inlet?)?;
    let inlet = self.builder.free_inlet(fan_in);
    Ok(ReversePortOps { builder: self.builder, inlet })
  }
}
