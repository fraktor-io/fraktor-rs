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

use super::{FlatMapPrefixDownstreamAction, NestedCancelPolicy};

#[cfg(test)]
#[path = "flat_map_prefix_cancel_test.rs"]
mod tests;

/// Decides what `FlatMapPrefix` does when its downstream cancels (`FlatMapPrefix.scala:113-129`).
///
/// `prefix_left` is the number of elements that the prefix still lacks, and `input_pulled` says
/// whether the upstream already has demand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlatMapPrefixCancel {
  materialized: bool,
  prefix_left: usize,
  input_pulled: bool,
}

impl FlatMapPrefixCancel {
  /// Describes the stage at the moment of the cancellation.
  #[must_use]
  pub const fn new(materialized: bool, prefix_left: usize, input_pulled: bool) -> Self {
    Self { materialized, prefix_left, input_pulled }
  }

  /// Returns the reaction under `policy`.
  #[must_use]
  pub const fn on_downstream_finish(self, policy: NestedCancelPolicy) -> FlatMapPrefixDownstreamAction {
    if self.materialized {
      return FlatMapPrefixDownstreamAction::CancelSubSink;
    }
    match policy {
      | NestedCancelPolicy::EagerCancellation => FlatMapPrefixDownstreamAction::FailNeverMaterializedAndCancel,
      | NestedCancelPolicy::PropagateToNested => {
        if self.prefix_left == 0 {
          FlatMapPrefixDownstreamAction::DeferAndMaterializeNow
        } else if self.input_pulled {
          FlatMapPrefixDownstreamAction::DeferAndAwaitInput
        } else {
          FlatMapPrefixDownstreamAction::DeferAndPull
        }
      },
    }
  }
}
