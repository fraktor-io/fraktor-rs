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

//! Overflow strategy of `buffer` (`OverflowStrategy.scala:34-98`).

/// What `buffer` does when an element arrives while the buffer is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowStrategyKind {
  /// Drops the oldest buffered element to make room (`OverflowStrategy.dropHead`).
  DropHead,
  /// Drops the youngest buffered element to make room (`OverflowStrategy.dropTail`).
  DropTail,
  /// Drops every buffered element to make room (`OverflowStrategy.dropBuffer`).
  DropBuffer,
  /// Stops pulling upstream until the buffer has room (`OverflowStrategy.backpressure`).
  Backpressure,
  /// Fails the stream with `BufferOverflowException` (`OverflowStrategy.fail`).
  Fail,
}

impl OverflowStrategyKind {
  /// Returns `true` only for [`Self::Backpressure`] (`OverflowStrategy.isBackpressure`).
  #[must_use]
  pub const fn is_backpressure(self) -> bool {
    matches!(self, Self::Backpressure)
  }

  /// Returns `true` when `Source.actorRef` accepts the strategy. An actor cannot follow the demand of
  /// the stream, so only [`Self::Backpressure`] is refused (`Source.scala:759`).
  #[must_use]
  pub const fn fits_actor_ref_source(self) -> bool {
    !self.is_backpressure()
  }
}
