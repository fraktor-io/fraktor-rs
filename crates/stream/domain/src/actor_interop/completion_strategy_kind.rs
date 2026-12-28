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

//! How a completion message ends `Source.actorRef` (`CompletionStrategy.scala:22-50`).

/// The strategy a `completionMatcher` returns for a completion message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionStrategyKind {
  /// Completes once the buffered elements are pushed (`CompletionStrategy.draining`).
  Draining,
  /// Completes at once, discarding the buffer (`CompletionStrategy.immediately`).
  Immediately,
}
