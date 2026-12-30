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

//! What a `Sink.actorRef` stage tells its target (`ActorRefSinkStage.scala:56-79`).

use crate::kernel::error::StreamError;

/// One delivery of the stage, before it becomes a message of the target's protocol.
pub(crate) enum PlainSinkSignal<T> {
  /// A stream element.
  Element(T),
  /// The upstream completed.
  Complete,
  /// The upstream failed, or the stage stopped abruptly.
  Failure(StreamError),
}
