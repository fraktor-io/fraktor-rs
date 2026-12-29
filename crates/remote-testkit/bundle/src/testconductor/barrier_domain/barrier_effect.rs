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

use super::CoordinationFault;

/// What the barrier coordinator does besides its change of state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::testconductor) enum BarrierEffect {
  /// Nothing.
  Noop,
  /// The input has no meaning in this state.
  Unhandled,
  /// Answers the sender alone.
  ReplyBarrierResult { success: bool },
  /// Starts the timer of a new barrier.
  ArmTimeout { deadline_nanos: u64 },
  /// Starts the timer again, for an earlier deadline.
  ReArmTimeout { deadline_nanos: u64 },
  /// Lets all arrived clients pass and stops the timer.
  CompleteBarrier,
  /// Stops the timer of a barrier at which nobody waits any more.
  CancelTimeout,
  /// Fails with `fault`.
  RaiseFault { fault: CoordinationFault },
}
