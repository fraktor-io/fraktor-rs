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

//! Active input cursor of `Concat` (`Graph.scala:1418-1450`).

/// Mirrors `Concat`'s `activeStream` over `input_ports` inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConcatCursor {
  /// Index of the input currently drained.
  pub active: u32,
  /// Number of inputs.
  pub input_ports: u32,
}

impl ConcatCursor {
  /// Starts at the first input (`Graph.scala:1418`).
  #[must_use]
  pub const fn new(input_ports: u32) -> Self {
    Self { active: 0, input_ports }
  }

  /// Returns `true` when `index` is the active input.
  #[must_use]
  pub const fn is_active(self, index: u32) -> bool {
    self.active == index
  }

  /// Handles completion of input `index`: only the active input advances the cursor
  /// (`Graph.scala:1439-1441`).
  #[must_use]
  pub const fn on_upstream_finish(self, index: u32) -> Self {
    if index == self.active {
      self.advance()
    } else {
      self
    }
  }

  /// Moves past the active input, used to skip inputs that already completed
  /// (`Graph.scala:1440-1443`).
  #[must_use]
  pub const fn advance(self) -> Self {
    if self.active < self.input_ports {
      Self { active: self.active + 1, input_ports: self.input_ports }
    } else {
      self
    }
  }

  /// Returns `true` when every input has been drained (`Graph.scala:1444`).
  #[must_use]
  pub const fn is_exhausted(self) -> bool {
    self.active >= self.input_ports
  }
}
