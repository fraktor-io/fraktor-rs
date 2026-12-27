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

//! How a timed wait ended.

/// How a wait with a limit on a [`WakeSignal`](crate::WakeSignal) ended.
///
/// Pekko's `Await.result` returns the value in the first case and throws a
/// `TimeoutException` in the second (`cluster/Cluster.scala:217-228`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[must_use]
pub enum WaitOutcome {
  /// The signal was raised, and the wait has lowered it.
  Signaled,
  /// The limit passed first.
  TimedOut,
}
