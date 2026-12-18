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

//! Shape of two-output fan-out junctions with independently typed outlets (`FanOutShapeN.scala.template`).

use crate::kernel::graph_ops::{Inlet, Outlet};

/// One inlet and two independently typed outlets.
pub struct FanOutShape2<I, A, B> {
  inlet: Inlet<I>,
  out0: Outlet<A>,
  out1: Outlet<B>,
}

impl<I, A, B> FanOutShape2<I, A, B> {
  /// Creates the shape of `inlet`, `out0` and `out1`.
  #[must_use]
  pub const fn new(inlet: Inlet<I>, out0: Outlet<A>, out1: Outlet<B>) -> Self {
    Self { inlet, out0, out1 }
  }

  /// Returns the inlet.
  #[must_use]
  pub const fn inlet(&self) -> Inlet<I> {
    self.inlet
  }

  /// Returns the first outlet.
  #[must_use]
  pub const fn out0(&self) -> Outlet<A> {
    self.out0
  }

  /// Returns the second outlet.
  #[must_use]
  pub const fn out1(&self) -> Outlet<B> {
    self.out1
  }
}
