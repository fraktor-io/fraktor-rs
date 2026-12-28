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

//! Decoded interpreter event for a connection (`GraphInterpreter.scala:646-695`).

/// The event decoded from a connection's `PortState` when dequeued by `GraphInterpreter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortEvent {
  /// Normal push delivery (`PUSH`).
  Push,
  /// Normal pull delivery (`PULL`).
  Pull,
  /// Downstream cancellation delivery (`CANCEL`).
  Cancel,
  /// Upstream completion delivery (`COMPLETE`, no pending push).
  Complete,
  /// Upstream failure delivery (`FAIL`, no pending push).
  Fail,
  /// Pending push must be delivered first and the connection re-enqueued for completion/failure.
  PushThenClose,
  /// No event is deliverable (e.g. both sides are already closed).
  NoEvent,
}
