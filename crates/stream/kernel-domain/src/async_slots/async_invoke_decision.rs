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

//! What an async callback does with one `invoke` (`GraphStage.scala:1483-1520`).

/// The callback's reaction to an event, decided by its [`AsyncCallbackPhase`](super::AsyncCallbackPhase).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsyncInvokeDecision {
  /// The stage has not started: keep the event, in order, for `onStart`.
  Queue,
  /// The stage runs: hand the event to the interpreter (`onAsyncInput`).
  Dispatch,
  /// The stage stopped: drop the event and fail its feedback with `StreamDetachedException`.
  Reject,
}
