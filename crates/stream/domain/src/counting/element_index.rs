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

//! The index that `zipWithIndex` gives to the next element.

#[cfg(test)]
#[path = "element_index_test.rs"]
mod tests;

/// The index that `zipWithIndex` gives to the next element (`private var index = 0L`,
/// `ZipWithIndex.scala:37`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElementIndex {
  index: i64,
}

impl ElementIndex {
  /// Starts at zero.
  #[must_use]
  pub const fn new() -> Self {
    Self { index: 0 }
  }

  /// Returns the index of the next element and moves on. Behind `i64::MAX` comes `i64::MIN`, as `index += 1`
  /// does for a `Long` (`ZipWithIndex.scala:39-40`).
  pub const fn advance(&mut self) -> i64 {
    let index = self.index;
    self.index = index.wrapping_add(1);
    index
  }
}

impl Default for ElementIndex {
  fn default() -> Self {
    Self::new()
  }
}
