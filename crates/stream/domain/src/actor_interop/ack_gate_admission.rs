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

//! Admission of an element by `Source.actorRefWithBackpressure` (`ActorRefBackpressureSource.scala:72-81`).

/// Whether an element sent to the backpressured actor-ref source is accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckGateAdmission {
  /// The slot was free: the element waits for demand.
  Accepted,
  /// An element is still waiting for its ack: the stage fails
  /// (`IllegalStateException: Received new element before ack was signaled back`).
  Overrun,
}
