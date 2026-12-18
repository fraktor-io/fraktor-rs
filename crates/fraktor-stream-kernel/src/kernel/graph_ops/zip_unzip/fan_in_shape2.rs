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

//! Shape of two-input fan-in junctions with independently typed inlets (`FanInShapeN.scala.template`).

use crate::kernel::graph_ops::{Inlet, Outlet};

/// Two independently typed inlets and one outlet.
pub struct FanInShape2<A, B, O> {
  in0: Inlet<A>,
  in1: Inlet<B>,
  out: Outlet<O>,
}

impl<A, B, O> FanInShape2<A, B, O> {
  /// Creates the shape of `in0`, `in1` and `out`.
  #[must_use]
  pub const fn new(in0: Inlet<A>, in1: Inlet<B>, out: Outlet<O>) -> Self {
    Self { in0, in1, out }
  }

  /// Returns the first inlet.
  #[must_use]
  pub const fn in0(&self) -> Inlet<A> {
    self.in0
  }

  /// Returns the second inlet.
  #[must_use]
  pub const fn in1(&self) -> Inlet<B> {
    self.in1
  }

  /// Returns the outlet.
  #[must_use]
  pub const fn out(&self) -> Outlet<O> {
    self.out
  }
}
