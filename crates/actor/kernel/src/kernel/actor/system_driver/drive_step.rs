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

//! Outcome of one turn taken by [`SystemDriver::step`](super::SystemDriver::step).

use core::time::Duration;

use super::DriveEnd;

/// Outcome of one cooperative turn taken by [`SystemDriver::step`](super::SystemDriver::step).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DriveStep {
  /// The turn ran work or stopped at the scheduler's catch-up tick budget;
  /// another turn is ready immediately without waiting.
  Ready,
  /// No work is ready now. Wait for the boundary's wake signal, up to the
  /// earliest timer deadline when present.
  Idle(Option<Duration>),
  /// The system has ended and needs no further turns.
  Finished(DriveEnd),
}
