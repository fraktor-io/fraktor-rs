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

//! Shape of fan-in junctions with N inlets and one outlet (`Shape.scala:330-350`).

use alloc::vec::Vec;

use super::{Inlet, Outlet};

/// `N` inlets and one outlet of the same element type.
pub struct UniformFanInShape<T> {
  inlets: Vec<Inlet<T>>,
  outlet: Outlet<T>,
}

impl<T> UniformFanInShape<T> {
  /// Creates the shape of `inlets` and `outlet`.
  #[must_use]
  pub const fn new(inlets: Vec<Inlet<T>>, outlet: Outlet<T>) -> Self {
    Self { inlets, outlet }
  }

  /// Returns inlet `index`.
  ///
  /// # Panics
  ///
  /// Panics when `index` is not below the number of inlets.
  #[must_use]
  pub fn in_port(&self, index: usize) -> Inlet<T> {
    self.inlets[index]
  }

  /// Returns every inlet in port order.
  #[must_use]
  pub fn inlets(&self) -> &[Inlet<T>] {
    &self.inlets
  }

  /// Returns the outlet.
  #[must_use]
  pub const fn outlet(&self) -> Outlet<T> {
    self.outlet
  }
}
