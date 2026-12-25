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

//! Events queued in `ActorGraphInterpreter`'s `shortCircuitBuffer`
//! (`ActorGraphInterpreter.scala:695-701,973-1025`).

use super::BoundaryEnvelope;

/// Event queued on an [`ActorGraphInterpreter`](super::ActorGraphInterpreter)'s same-actor
/// `shortCircuitBuffer`.
pub(crate) enum ShortCircuitEvent {
  /// Initialize one newly registered subfused shell (`ActorGraphInterpreter.Resume`).
  Resume,
  /// Continue executing a suspended shell that hit `shellEventLimit` with remaining actor quota
  /// (`ActorGraphInterpreter.ResumeShell`).
  ResumeShell(u64),
  /// Same-actor boundary event delivery (`ActorGraphInterpreter.BoundaryEvent`).
  Boundary(BoundaryEnvelope),
  /// Same-actor `AsyncCallback` wake (`ActorGraphInterpreter.AsyncInput`).
  AsyncInput(u64),
}
