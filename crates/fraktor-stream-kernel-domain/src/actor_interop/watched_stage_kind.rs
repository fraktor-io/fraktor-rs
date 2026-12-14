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

//! Which operator owns a `WatchedActorTerminatedException` (`Ops.scala:1619-1620`,
//! `Flow.scala:1530-1534`).

/// Identifies whether the watched actor failure came from `Flow.watch` or `Flow.ask`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchedStageKind {
  /// Plain `Flow.watch`, reporting stage name `"Watch"`.
  Watch,
  /// `Flow.ask`, renaming the watched failure stage name to `"ask()"`.
  Ask,
}

impl WatchedStageKind {
  /// Selects [`Self::Ask`] when `is_ask` is `true`, and [`Self::Watch`] otherwise.
  #[must_use]
  pub const fn for_ask(is_ask: bool) -> Self {
    if is_ask {
      Self::Ask
    } else {
      Self::Watch
    }
  }

  /// Renames a watched failure originating inside `Flow.ask` to [`Self::Ask`]
  /// (`Flow.scala:1530-1534`).
  #[must_use]
  pub const fn renamed_for_ask(self) -> Self {
    match self {
      | Self::Watch | Self::Ask => Self::Ask,
    }
  }

  /// Returns `true` when this stage kind is [`Self::Ask`].
  #[must_use]
  pub const fn is_ask(self) -> bool {
    matches!(self, Self::Ask)
  }
}
