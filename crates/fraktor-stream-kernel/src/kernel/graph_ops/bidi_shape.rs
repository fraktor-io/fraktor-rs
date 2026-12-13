// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The two directed channels of a bidirectional graph (`Shape.scala`).

use super::FlowShape;

/// Two independently typed inlet/outlet pairs.
pub struct BidiShape<I1, O1, I2, O2> {
  top: FlowShape<I1, O1>,
  bottom: FlowShape<I2, O2>,
}

impl<I1, O1, I2, O2> BidiShape<I1, O1, I2, O2> {
  /// Creates a shape from its two channels.
  #[must_use]
  pub const fn new(top: FlowShape<I1, O1>, bottom: FlowShape<I2, O2>) -> Self {
    Self { top, bottom }
  }

  /// Returns the first channel.
  #[must_use]
  pub const fn top(&self) -> &FlowShape<I1, O1> {
    &self.top
  }

  /// Returns the second channel.
  #[must_use]
  pub const fn bottom(&self) -> &FlowShape<I2, O2> {
    &self.bottom
  }

  pub(crate) fn reversed(self) -> BidiShape<I2, O2, I1, O1> {
    BidiShape::new(self.bottom, self.top)
  }
}
