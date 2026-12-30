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

//! The next step of `statefulMapConcat` while nothing fails.

/// What the stage does next (`pushPull`, `Ops.scala:2567-2577`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatefulMapConcatStep {
  /// Push the next element of the iterator.
  Push,
  /// Ask the upstream for an element.
  Pull,
  /// Ask the accumulator for its last elements and complete behind them.
  Finish,
  /// Wait for the demand of the downstream.
  Wait,
}

impl StatefulMapConcatStep {
  /// Decides how to serve the downstream (`Ops.scala:2568-2577`).
  #[must_use]
  pub const fn on_demand(has_next: bool, upstream_ended: bool) -> Self {
    match (has_next, upstream_ended) {
      | (true, _) => Self::Push,
      | (false, false) => Self::Pull,
      | (false, true) => Self::Finish,
    }
  }

  /// Decides what follows a pushed element (`Ops.scala:2571-2574`).
  #[must_use]
  pub const fn after_push(has_next: bool, upstream_ended: bool) -> Self {
    if upstream_ended && !has_next {
      Self::Finish
    } else {
      Self::Wait
    }
  }

  /// Decides what the end of the upstream starts (`onUpstreamFinish`, `Ops.scala:2595`).
  #[must_use]
  pub const fn on_upstream_finish(has_next: bool) -> Self {
    if has_next {
      Self::Wait
    } else {
      Self::Finish
    }
  }
}
