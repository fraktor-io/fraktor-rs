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

//! Shape with one outlet (`SourceShape`).

use super::OutletId;

/// Shape of a source stage with a single outlet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceShape {
  out: OutletId,
}

impl SourceShape {
  /// Creates a `SourceShape` for `out`.
  #[must_use]
  pub const fn new(out: OutletId) -> Self {
    Self { out }
  }

  /// Returns the outlet identifier.
  #[must_use]
  pub const fn out(self) -> OutletId {
    self.out
  }
}
