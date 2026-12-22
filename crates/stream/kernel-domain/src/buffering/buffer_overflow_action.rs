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

//! Action of `buffer` on one upstream element (`Ops.scala:961-1017`).

/// What the `buffer` stage does with an element that is not passed straight downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferOverflowAction {
  /// Enqueues the element and pulls upstream.
  EnqueueAndPull,
  /// Drops the oldest buffered element, enqueues the new one, and pulls (`DropHead`).
  DropHeadEnqueuePull,
  /// Drops the youngest buffered element, enqueues the new one, and pulls (`DropTail`).
  DropTailEnqueuePull,
  /// Clears the buffer, enqueues the new element, and pulls (`DropBuffer`).
  DropAllEnqueuePull,
  /// Enqueues the element and stops pulling because the buffer is now full (`Backpressure`).
  EnqueueAndBackpressure,
  /// Fails the stage with `BufferOverflowException` (`Fail`).
  FailOverflow,
}
