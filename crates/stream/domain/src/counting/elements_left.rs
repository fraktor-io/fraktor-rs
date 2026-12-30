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

//! The elements that `take` still emits, or that `drop` still drops.

/// The elements that `take` still emits, or that `drop` still drops (`private var left: Long`,
/// `Ops.scala:358,387`).
///
/// The count of the user is signed. Zero and every negative count leave nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElementsLeft {
  left: i64,
}

impl ElementsLeft {
  /// Starts with the `count` of the user.
  #[must_use]
  pub const fn new(count: i64) -> Self {
    Self { left: count }
  }

  /// Returns whether no element is left (`left <= 0`, `Ops.scala:365,369`).
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.left <= 0
  }

  /// Counts one element, and returns whether it was one of those left (`Ops.scala:361-364,390-393`).
  pub const fn count_one(&mut self) -> bool {
    if self.left > 0 {
      self.left -= 1;
      true
    } else {
      false
    }
  }
}
