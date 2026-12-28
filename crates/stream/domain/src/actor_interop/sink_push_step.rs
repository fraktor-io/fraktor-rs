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

//! Outcome of `onPush` in `Sink.actorRefWithBackpressure` (`ActorRefBackpressureSinkStage.scala:87-94`).

/// What the backpressured actor-ref sink does after buffering a pushed element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkPushStep {
  /// An ack was waiting: send the buffer's head now and consume the ack.
  pub send_head: bool,
  /// The buffer has room left: pull upstream again.
  pub pull: bool,
}
