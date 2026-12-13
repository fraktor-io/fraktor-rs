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

//! How a completion message ends an actor-ref source (`CompletionStrategy.scala:22-50`).

use fraktor_stream_kernel_domain::actor_interop::CompletionStrategyKind;

/// The strategy a [`CompletionMatcher`](super::CompletionMatcher) returns for a completion message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionStrategy {
  /// Pushes the buffered elements first, then completes (`CompletionStrategy.draining`).
  Draining,
  /// Completes at once and discards the buffer (`CompletionStrategy.immediately`).
  Immediately,
}

impl CompletionStrategy {
  /// Returns the pure strategy kind the domain judges.
  #[must_use]
  pub const fn kind(self) -> CompletionStrategyKind {
    match self {
      | Self::Draining => CompletionStrategyKind::Draining,
      | Self::Immediately => CompletionStrategyKind::Immediately,
    }
  }
}
