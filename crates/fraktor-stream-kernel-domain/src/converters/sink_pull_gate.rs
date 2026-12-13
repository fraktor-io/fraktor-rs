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

//! Whether `asInputStream` pulls the next element (`InputStreamSinkStage.scala:78-80`).

/// The stage's view of its bounded queue when it decides to pull.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkPullGate {
  /// Free slots in the queue shared with the reader.
  pub queue_remaining: i32,
  /// `true` while a pull is outstanding.
  pub already_pulled: bool,
}

impl SinkPullGate {
  /// Captures the queue's free slots and whether a pull is outstanding.
  #[must_use]
  pub const fn new(queue_remaining: i32, already_pulled: bool) -> Self {
    Self { queue_remaining, already_pulled }
  }

  /// Returns `true` when the stage may pull: more than one free slot, one kept for the terminal
  /// marker, and no pull outstanding (`InputStreamSinkStage.scala:78-80`).
  #[must_use]
  pub const fn may_pull(self) -> bool {
    self.queue_remaining > 1 && !self.already_pulled
  }
}
