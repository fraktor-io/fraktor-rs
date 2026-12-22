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

//! What a stream reference stage does after a pairing event.

use super::{StreamRefMessage, StreamRefTimer};

/// One effect of a [`SourceRefState`](super::SourceRefState) or
/// [`SinkRefState`](super::SinkRefState) transition, for the stage to carry
/// out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamRefCommand {
  /// Send the message to the partner (`partner ! message`).
  SendToPartner(StreamRefMessage),
  /// Watch the partner (`self.watch(partner)`).
  WatchPartner,
  /// Stop watching the partner (`self.unwatch(partner)`).
  UnwatchPartner,
  /// Schedule the deadline (`scheduleOnce`).
  Schedule(StreamRefTimer),
  /// Cancel the scheduled timer (`cancelTimer`).
  CancelTimer(StreamRefTimer),
  /// Pull the upstream port (`pull(in)`).
  PullUpstream,
  /// Append the element just received to the receive buffer
  /// (`receiveBuffer.enqueue`).
  BufferElement,
  /// Push the oldest buffered element downstream (`push(out, element)`).
  PushDownstream,
  /// Complete the stage (`completeStage`).
  CompleteStage,
  /// Cancel the stage (`cancelStage`).
  CancelStage,
  /// Fail the stage (`failStage`, or a protocol violation Pekko throws).
  FailStage,
}
