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

//! Shape of fan-in junctions with 2 to 22 independently typed inlets (`FanInShapeN.scala.template`).

use super::ElementTuple;
use crate::kernel::shape::Outlet;

/// One typed inlet for each element of the tuple `I`, and one outlet (`FanInShape2` to `FanInShape22`).
pub struct FanInTupleShape<I: ElementTuple, O> {
  inlets: I::Inlets,
  outlet: Outlet<O>,
}

impl<I: ElementTuple, O> FanInTupleShape<I, O> {
  /// Creates the shape of `inlets` and `outlet`.
  #[must_use]
  pub const fn new(inlets: I::Inlets, outlet: Outlet<O>) -> Self {
    Self { inlets, outlet }
  }

  /// Returns the inlets as a tuple, so that `inlets().0` is `in0`.
  #[must_use]
  pub const fn inlets(&self) -> I::Inlets {
    self.inlets
  }

  /// Returns the outlet.
  #[must_use]
  pub const fn out(&self) -> Outlet<O> {
    self.outlet
  }
}
