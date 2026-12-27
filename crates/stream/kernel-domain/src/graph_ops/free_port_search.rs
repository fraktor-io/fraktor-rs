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

//! Lowest-index free port search of `~>` / `<~` auto allocation (`Graph.scala:1865-1920`).

use super::{GraphWiringError, PortSlot};

/// Fold state that keeps the lowest-index unwired port offered so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreePortSearch {
  found: bool,
  index: usize,
}

impl FreePortSearch {
  /// Starts a search that has found nothing yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { found: false, index: 0 }
  }

  /// Offers the port at `index`; the first unwired port offered wins.
  #[must_use]
  pub const fn offer(self, index: usize, slot: PortSlot) -> Self {
    if !self.found && !slot.wired {
      Self { found: true, index }
    } else {
      self
    }
  }

  /// Returns the chosen port index, or `NoFreePort` when every offered port is wired
  /// (`Graph.scala:1962-1975`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::NoFreePort`] when no unwired port was offered, including when no
  /// port was offered at all.
  pub const fn result(self) -> Result<usize, GraphWiringError> {
    if self.found {
      Ok(self.index)
    } else {
      Err(GraphWiringError::NoFreePort)
    }
  }
}

impl Default for FreePortSearch {
  fn default() -> Self {
    Self::new()
  }
}
