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

//! Shape of `MergePreferred` (`Graph.scala:189-198`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::kernel::shape::{Inlet, Outlet};

/// One preferred inlet, one or more secondary inlets and one outlet of the same element type.
pub struct MergePreferredShape<T> {
  secondary: DropOneByOne<Vec<Inlet<T>>>,
  preferred: Inlet<T>,
  outlet: Outlet<T>,
}

impl<T> MergePreferredShape<T> {
  pub(super) const fn new(secondary: Vec<Inlet<T>>, preferred: Inlet<T>, outlet: Outlet<T>) -> Self {
    Self { secondary: DropOneByOne(secondary), preferred, outlet }
  }

  /// Returns the preferred inlet.
  #[must_use]
  pub const fn preferred(&self) -> Inlet<T> {
    self.preferred
  }

  /// Returns the secondary inlet `index`.
  ///
  /// # Panics
  ///
  /// Panics when `index` is not below the number of secondary inlets.
  #[must_use]
  pub fn in_port(&self, index: usize) -> Inlet<T> {
    self.secondary[index]
  }

  /// Returns the number of secondary inlets.
  #[must_use]
  pub const fn secondary_ports(&self) -> usize {
    self.secondary.0.len()
  }

  /// Returns the outlet.
  #[must_use]
  pub const fn outlet(&self) -> Outlet<T> {
    self.outlet
  }
}
