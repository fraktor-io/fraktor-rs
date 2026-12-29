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

//! What a split does with an opened substream (`Split.handOver`, `StreamOfStreams.scala:662-675`).

/// How `splitWhen` and `splitAfter` go on once they have the next substream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitHandover {
  /// Completes the stage: `out` is closed, so nobody can take a substream.
  CompleteStage,
  /// Pushes the substream to `out`.
  PushSubstream,
  /// Pulls `in`: `out` has demand, but the substream has no element yet.
  PullElement,
  /// Keeps the substream until `out` has demand.
  WaitForDemand,
}

impl SplitHandover {
  /// Decides for a substream that holds its first element (`holds_first`) or nothing.
  ///
  /// `splitWhen` only opens substreams that hold one, so the split decision of `:672` adds nothing.
  #[must_use]
  pub const fn decide(out_closed: bool, out_available: bool, holds_first: bool) -> Self {
    match (out_closed, out_available, holds_first) {
      | (true, _, _) => Self::CompleteStage,
      | (false, false, _) => Self::WaitForDemand,
      | (false, true, true) => Self::PushSubstream,
      | (false, true, false) => Self::PullElement,
    }
  }
}
