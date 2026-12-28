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

//! What ordered `mapAsync` does when it tries to emit (`pushNextIfPossible`, `Ops.scala:1453-1484`).

use super::HeadSlot;

/// The ordered stage's next move, decided from its head slot and its outlet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderedEmitDecision {
  /// Nothing can be emitted: the buffer is empty, or its head has not completed and blocks the
  /// line to keep the order. The stage pulls if it has room (`pullIfNeeded`).
  PullIfNeeded,
  /// The head completed but downstream has not pulled: wait for `onPull`.
  Wait,
  /// Dequeue the head and push its element.
  Emit,
  /// Dequeue the head and ask the supervision directive for its failure.
  Supervise,
}

impl OrderedEmitDecision {
  /// Decides from the `head` slot and whether the outlet is available.
  #[must_use]
  pub const fn decide(head: HeadSlot, out_available: bool) -> Self {
    match head {
      | HeadSlot::Empty | HeadSlot::Pending => Self::PullIfNeeded,
      | HeadSlot::Succeeded => {
        if out_available {
          Self::Emit
        } else {
          Self::Wait
        }
      },
      | HeadSlot::Failed => {
        if out_available {
          Self::Supervise
        } else {
          Self::Wait
        }
      },
    }
  }
}
