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

//! Ports of a [`PartialGraph`](super::PartialGraph) after it was added to a builder.

use alloc::vec::Vec;

use super::{Inlet, Outlet};

/// Exposed ports of an added partial graph, in exposure order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartialGraphPorts {
  inlets: Vec<(usize, usize)>,
  outlets: Vec<(usize, usize)>,
}

impl PartialGraphPorts {
  pub(crate) const fn new(inlets: Vec<(usize, usize)>, outlets: Vec<(usize, usize)>) -> Self {
    Self { inlets, outlets }
  }

  /// Returns exposed inlet `index` typed as `Inlet<T>`.
  ///
  /// # Panics
  ///
  /// Panics when `index` is not below the number of exposed inlets.
  #[must_use]
  pub fn inlet<T>(&self, index: usize) -> Inlet<T> {
    let (stage, port) = self.inlets[index];
    Inlet::new(stage, port)
  }

  /// Returns exposed outlet `index` typed as `Outlet<T>`.
  ///
  /// # Panics
  ///
  /// Panics when `index` is not below the number of exposed outlets.
  #[must_use]
  pub fn outlet<T>(&self, index: usize) -> Outlet<T> {
    let (stage, port) = self.outlets[index];
    Outlet::new(stage, port)
  }
}
