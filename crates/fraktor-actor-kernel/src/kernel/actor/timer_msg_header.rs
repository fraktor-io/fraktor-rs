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

//! Metadata carried by internal timer envelopes.

use alloc::string::String;

use super::TimerOwnerId;

/// Identifies a scheduled timer delivery for stale-message filtering.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TimerMsgHeader {
  /// Timer registration key.
  pub(crate) key: String,
  /// Monotonic generation counter within the owning scheduler.
  pub(crate) generation: u64,
  /// Identity of the `TimerSchedulerImpl` incarnation that scheduled this tick.
  pub(crate) owner: TimerOwnerId,
}
