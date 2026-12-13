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

//! Overflow strategy of `buffer` (`OverflowStrategy`, `OverflowStrategy.scala:34-164`).

use fraktor_stream_kernel_domain::buffering::OverflowStrategyKind;

/// What [`BufferStage`](super::BufferStage) does when an element arrives while it is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowStrategy {
  /// Drops the oldest buffered element to make room (`OverflowStrategy.dropHead`).
  DropHead,
  /// Drops the youngest buffered element to make room (`OverflowStrategy.dropTail`).
  DropTail,
  /// Drops every buffered element to make room (`OverflowStrategy.dropBuffer`).
  DropBuffer,
  /// Stops pulling upstream until the buffer has room (`OverflowStrategy.backpressure`).
  Backpressure,
  /// Fails the stream with [`BufferOverflowError`](crate::kernel::error::BufferOverflowError)
  /// (`OverflowStrategy.fail`).
  Fail,
}

impl OverflowStrategy {
  /// Returns the pure strategy kind judged by `BufferOverflowPolicy::decide`.
  #[must_use]
  pub const fn kind(self) -> OverflowStrategyKind {
    match self {
      | Self::DropHead => OverflowStrategyKind::DropHead,
      | Self::DropTail => OverflowStrategyKind::DropTail,
      | Self::DropBuffer => OverflowStrategyKind::DropBuffer,
      | Self::Backpressure => OverflowStrategyKind::Backpressure,
      | Self::Fail => OverflowStrategyKind::Fail,
    }
  }
}
