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

//! Graph shape trait for reindexing and port enumeration (`Shape.scala`).

use alloc::{vec, vec::Vec};

use super::{BidiShape, FlowShape, Inlet, Outlet, UniformFanInShape, UniformFanOutShape};

/// A graph shape whose stage indices can be offset when embedded and whose open ports can be listed.
pub trait Shape: Sized {
  /// Returns a copy of this shape with every stage index shifted by `offset`.
  #[must_use]
  fn reindex(&self, offset: usize) -> Self;

  /// Returns all `(stage, port)` inlet addresses exposed by this shape.
  #[must_use]
  fn inlet_ports(&self) -> Vec<(usize, usize)>;

  /// Returns all `(stage, port)` outlet addresses exposed by this shape.
  #[must_use]
  fn outlet_ports(&self) -> Vec<(usize, usize)>;
}

impl Shape for () {
  fn reindex(&self, _offset: usize) -> Self {}

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    Vec::new()
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    Vec::new()
  }
}

impl<T> Shape for Inlet<T> {
  fn reindex(&self, offset: usize) -> Self {
    Self::new(self.stage() + offset, self.port())
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    vec![(self.stage(), self.port())]
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    Vec::new()
  }
}

impl<T> Shape for Outlet<T> {
  fn reindex(&self, offset: usize) -> Self {
    Self::new(self.stage() + offset, self.port())
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    Vec::new()
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    vec![(self.stage(), self.port())]
  }
}

impl<In, Out> Shape for FlowShape<In, Out> {
  fn reindex(&self, offset: usize) -> Self {
    Self::new(self.inlet().reindex(offset), self.outlet().reindex(offset))
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    self.inlet().inlet_ports()
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    self.outlet().outlet_ports()
  }
}

impl<T, O> Shape for UniformFanInShape<T, O> {
  fn reindex(&self, offset: usize) -> Self {
    let inlets = self.inlets().iter().map(|inlet| inlet.reindex(offset)).collect();
    Self::new(inlets, self.outlet().reindex(offset))
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    self.inlets().iter().map(|inlet| (inlet.stage(), inlet.port())).collect()
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    self.outlet().outlet_ports()
  }
}

impl<In, Out> Shape for UniformFanOutShape<In, Out> {
  fn reindex(&self, offset: usize) -> Self {
    let outlets = self.outlets().iter().map(|outlet| outlet.reindex(offset)).collect();
    Self::new(self.inlet().reindex(offset), outlets)
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    self.inlet().inlet_ports()
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    self.outlets().iter().map(|outlet| (outlet.stage(), outlet.port())).collect()
  }
}

impl<I1, O1, I2, O2> Shape for BidiShape<I1, O1, I2, O2> {
  fn reindex(&self, offset: usize) -> Self {
    Self::new(self.top().reindex(offset), self.bottom().reindex(offset))
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    let mut ports = self.top().inlet_ports();
    ports.extend(self.bottom().inlet_ports());
    ports
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    let mut ports = self.top().outlet_ports();
    ports.extend(self.bottom().outlet_ports());
    ports
  }
}

impl<A: Shape, B: Shape> Shape for (A, B) {
  fn reindex(&self, offset: usize) -> Self {
    (self.0.reindex(offset), self.1.reindex(offset))
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    let mut ports = self.0.inlet_ports();
    ports.extend(self.1.inlet_ports());
    ports
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    let mut ports = self.0.outlet_ports();
    ports.extend(self.1.outlet_ports());
    ports
  }
}
