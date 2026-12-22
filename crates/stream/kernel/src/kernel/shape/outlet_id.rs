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

//! Strongly typed stage-local outlet index.

/// Stage-local index identifying an output port (`Outlet`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OutletId {
  index: usize,
}

impl OutletId {
  /// Creates an `OutletId` from a stage-local zero-based index.
  #[must_use]
  pub const fn new(index: usize) -> Self {
    Self { index }
  }

  /// Returns the zero-based port index.
  #[must_use]
  pub const fn index(self) -> usize {
    self.index
  }
}
