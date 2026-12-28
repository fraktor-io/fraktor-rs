// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal supervision signals delivered outside the public `Signal` enum.

use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterSuppression;

/// Internal timer signals used by `RestartSupervisor` to drive backoff restarts
/// and restart-count resets without polluting [`Signal`](crate::behavior::Signal).
///
/// They have `DeadLetterSuppression`, as in Pekko (`Supervision.scala:202-207`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SupervisorSignal {
  /// Signals that the scheduled backoff delay has elapsed for `owner_id`.
  ScheduledRestart {
    /// Identifier of the `RestartSupervisor` instance that scheduled this restart.
    owner_id: u64,
  },
  /// Signals that healthy execution elapsed and `restart_count` may reset if it
  /// still equals `current`.
  ResetRestartCount {
    /// The `restart_count` value observed when the reset timer was scheduled.
    current: u32,
    /// Identifier of the `RestartSupervisor` instance that scheduled this reset.
    owner_id: u64,
  },
}

impl DeadLetterSuppression for SupervisorSignal {}
