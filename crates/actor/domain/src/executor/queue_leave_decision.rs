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

//! What a worker that leaves a queue does about it.

/// What a worker that leaves a queue does about it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum QueueLeaveDecision {
  /// Nothing, because other workers are left.
  LeaveToOthers,
  /// Ask for the one thread that takes the place of the workers.
  Rescue,
  /// Refuse every later task, and release the ones that wait.
  Close,
}
