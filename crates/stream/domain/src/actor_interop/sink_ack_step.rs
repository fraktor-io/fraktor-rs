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

//! Outcome of an ack to `Sink.actorRefWithBackpressure` (`ActorRefBackpressureSinkStage.scala:53-68`).

/// What the backpressured actor-ref sink does with an ack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkAckStep {
  /// Nothing is buffered: remember the ack for the next element.
  AwaitElement,
  /// Nothing is buffered and upstream has finished: send the completion message and complete.
  Finish,
  /// Send the buffer's head; `repull` when the full buffer had stopped pulling.
  SendHead {
    /// Pull upstream again before sending, because `onPush` stopped pulling on a full buffer.
    repull: bool,
  },
}
