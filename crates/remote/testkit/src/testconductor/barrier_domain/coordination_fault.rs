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

/// Why the barrier coordinator fails (`Conductor.scala:561-583`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::testconductor) enum CoordinationFault {
  /// The deadline of the open barrier has passed.
  BarrierTimeout,
  /// A client has given the open barrier up.
  FailedBarrier,
  /// The name of a new client is taken.
  DuplicateNode,
  /// A client names another barrier than the open one.
  WrongBarrier,
  /// There is no client to remove.
  BarrierEmpty,
  /// A client has left while others wait at a barrier.
  ClientLost,
}
