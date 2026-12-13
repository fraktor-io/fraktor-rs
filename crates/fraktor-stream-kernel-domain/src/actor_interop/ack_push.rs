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

//! Outcome of `tryPush` in `Source.actorRefWithBackpressure` (`ActorRefBackpressureSource.scala:86-97`).

use super::AckGate;

/// What one push attempt of the backpressured actor-ref source does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckPush {
  /// The gate after the attempt.
  pub gate: AckGate,
  /// The pending element is pushed, the slot cleared, and only then the ack sent.
  pub push_and_ack: bool,
  /// The stage completes.
  pub complete: bool,
}
