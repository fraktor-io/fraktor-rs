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

//! Shape with one inlet (`SinkShape`).

use super::InletId;

/// Shape of a sink stage with a single inlet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkShape {
  inlet: InletId,
}

impl SinkShape {
  /// Creates a `SinkShape` for `inlet`.
  #[must_use]
  pub const fn new(inlet: InletId) -> Self {
    Self { inlet }
  }

  /// Returns the inlet identifier.
  #[must_use]
  pub const fn inlet(self) -> InletId {
    self.inlet
  }
}
