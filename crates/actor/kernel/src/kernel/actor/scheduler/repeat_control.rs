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

//! Decision a repeating round returns to its scheduler.

/// Tells a [`Scheduler`](super::Scheduler) whether a fixed-delay or
/// fixed-rate reservation continues after the round that returned it.
///
/// [`Stop`](Self::Stop) mirrors Pekko's repeating body throwing
/// `SchedulerException`: the scheduler does not schedule the next round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepeatControl {
  /// Schedule the next round.
  Continue,
  /// Do not schedule the next round.
  Stop,
}
