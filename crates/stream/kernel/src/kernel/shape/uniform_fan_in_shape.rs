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

//! Shape of fan-in junctions with N inlets and one outlet (`UniformFanInShape.scala:29-45`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{Inlet, Outlet};

/// `N` inlets of the element type `T` and one outlet of the element type `O`.
pub struct UniformFanInShape<T, O = T> {
  inlets: DropOneByOne<Vec<Inlet<T>>>,
  outlet: Outlet<O>,
}

impl<T, O> UniformFanInShape<T, O> {
  /// Creates the shape of `inlets` and `outlet`.
  #[must_use]
  pub const fn new(inlets: Vec<Inlet<T>>, outlet: Outlet<O>) -> Self {
    Self { inlets: DropOneByOne(inlets), outlet }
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
  pub const fn outlet(&self) -> Outlet<O> {
    self.outlet
  }
}
