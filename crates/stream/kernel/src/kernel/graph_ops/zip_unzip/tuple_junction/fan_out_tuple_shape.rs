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

//! Shape of fan-out junctions with 2 to 22 independently typed outlets (`FanOutShapeN.scala.template`).

use super::ElementTuple;
use crate::kernel::shape::Inlet;

/// One inlet, and one typed outlet for each element of the tuple `T` (`FanOutShape2` to `FanOutShape22`).
pub struct FanOutTupleShape<I, T: ElementTuple> {
  inlet: Inlet<I>,
  outlets: T::Outlets,
}

impl<I, T: ElementTuple> FanOutTupleShape<I, T> {
  /// Creates the shape of `inlet` and `outlets`.
  #[must_use]
  pub const fn new(inlet: Inlet<I>, outlets: T::Outlets) -> Self {
    Self { inlet, outlets }
  }

  /// Returns the inlet.
  #[must_use]
  pub const fn inlet(&self) -> Inlet<I> {
    self.inlet
  }

  /// Returns the outlets as a tuple, so that `outlets().0` is `out0`.
  #[must_use]
  pub const fn outlets(&self) -> T::Outlets {
    self.outlets
  }
}
