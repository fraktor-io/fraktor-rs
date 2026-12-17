// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Lifecycle phase of [`FlushOnShutdownCoordinator`](super::FlushOnShutdownCoordinator).

/// Phase of coordinated Artery flush-on-shutdown draining (`FlushOnShutdown.scala:43-101`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FlushShutdownState {
  /// Transport is running normally and accepting outbound messages.
  #[default]
  Idle,
  /// Shutdown has started and is awaiting remaining `FlushAck` confirmations.
  Flushing,
  /// All expected `FlushAck` confirmations arrived and queued messages were drained.
  Completed,
  /// Shutdown flush timed out before all associations acknowledged.
  TimedOut,
}
