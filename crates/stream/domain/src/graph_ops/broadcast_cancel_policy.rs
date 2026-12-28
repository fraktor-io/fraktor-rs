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

//! Cancellation policy of `Broadcast` (`Graph.scala:627-650,737-748`).

/// `eagerCancel` with the v2.0.0 `nonEagerCancelOutputs` exemption of `Broadcast`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BroadcastCancelPolicy {
  eager_cancel: bool,
}

impl BroadcastCancelPolicy {
  /// Creates a policy, rejecting non-eager outputs when `eager_cancel` is false
  /// (`Graph.scala:640-643`).
  pub const fn new(eager_cancel: bool, has_non_eager_outputs: bool) -> Option<Self> {
    if !eager_cancel && has_non_eager_outputs {
      None
    } else {
      Some(Self { eager_cancel })
    }
  }

  /// Returns `true` when `nonEagerCancelOutputs` index `index` lies in `[0, output_ports)`
  /// (`Graph.scala:644-646`).
  #[must_use]
  pub const fn accepts_non_eager_index(index: usize, output_ports: usize) -> bool {
    index < output_ports
  }

  /// Returns `true` when cancelling an output with the given non-eager flag cancels the stage
  /// at once (`Graph.scala:738`).
  #[must_use]
  pub const fn cancels_stage_eagerly(self, non_eager_output: bool) -> bool {
    self.eager_cancel && !non_eager_output
  }
}
