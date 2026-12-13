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

//! Input selection for a primary stream with an empty-stream fallback.

/// The two input roles of OrElse (`Graph.scala:1489-1545`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrElseInput {
  /// Source preferred while it remains open.
  Primary,
  /// Source selected when the primary finishes empty.
  Fallback,
}

impl OrElseInput {
  /// Selects the input to pull, or returns none when no more elements can arrive.
  ///
  /// Emitting a primary element closes the fallback before the next selection.
  #[must_use]
  pub const fn select(primary_open: bool, fallback_open: bool) -> Option<Self> {
    if primary_open {
      Some(Self::Primary)
    } else if fallback_open {
      Some(Self::Fallback)
    } else {
      None
    }
  }

  /// Returns whether delivering an element closes the fallback.
  #[must_use]
  pub const fn closes_fallback(self, fallback_open: bool) -> bool {
    match self {
      | Self::Primary => fallback_open,
      | Self::Fallback => false,
    }
  }
}
