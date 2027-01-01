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

//! Shape of fan-out junctions with one inlet and N outlets (`UniformFanOutShape.scala:18-42`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{Inlet, Outlet};

/// One inlet of the element type `In` and `N` outlets of the element type `Out`.
pub struct UniformFanOutShape<In, Out = In> {
  inlet: Inlet<In>,
  outlets: DropOneByOne<Vec<Outlet<Out>>>,
}

impl<In, Out> UniformFanOutShape<In, Out> {
  /// Creates the shape of `inlet` and `outlets`.
  #[must_use]
  pub const fn new(inlet: Inlet<In>, outlets: Vec<Outlet<Out>>) -> Self {
    Self { inlet, outlets: DropOneByOne(outlets) }
  }

  /// Returns the inlet.
  #[must_use]
  pub const fn inlet(&self) -> Inlet<In> {
    self.inlet
  }

  /// Returns outlet `index`.
  ///
  /// # Panics
  ///
  /// Panics when `index` is not below the number of outlets.
  #[must_use]
  pub fn out(&self, index: usize) -> Outlet<Out> {
    self.outlets[index]
  }

  /// Returns every outlet in port order.
  #[must_use]
  pub fn outlets(&self) -> &[Outlet<Out>] {
    &self.outlets
  }
}
