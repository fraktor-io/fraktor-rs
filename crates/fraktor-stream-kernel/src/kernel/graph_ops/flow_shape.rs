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

//! Shape with one inlet and one outlet (`Shape.scala:300-330`).

use super::{Inlet, Outlet};

/// One inlet and one outlet of a GraphDSL stage.
pub struct FlowShape<In, Out> {
  inlet: Inlet<In>,
  outlet: Outlet<Out>,
}

impl<In, Out> FlowShape<In, Out> {
  /// Creates the shape of `inlet` and `outlet`.
  #[must_use]
  pub const fn new(inlet: Inlet<In>, outlet: Outlet<Out>) -> Self {
    Self { inlet, outlet }
  }

  /// Returns the inlet.
  #[must_use]
  pub const fn inlet(&self) -> Inlet<In> {
    self.inlet
  }

  /// Returns the outlet.
  #[must_use]
  pub const fn outlet(&self) -> Outlet<Out> {
    self.outlet
  }
}
