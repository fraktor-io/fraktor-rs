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

//! Pure start-wait step decisions shared by `TestActorRef::wait_for_start`
//! and `TestFsmRef::start` (#2008), proven in `tools/lean/product/StartWait/Proofs.lean`.

use core::time::Duration;

/// Outcome of one iteration of the lock-free start-wait loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartWaitStep {
  /// The actor or state machine has started and is ready to return.
  Started,
  /// The actor or state machine closed before completing startup.
  FailedToStart,
  /// The default startup timeout elapsed before startup completed.
  TimedOut,
  /// Startup is still pending before the deadline; attempt one
  /// step via `try_run_one`.
  DriveNonBlocking,
}

impl StartWaitStep {
  /// Decides the next action from lock-free startup/closure flags and whether
  /// the current instant is still before the startup deadline.
  pub(crate) const fn decide(
    has_started: bool,
    is_closed: bool,
    before_deadline: bool,
    fail_if_closed_after_start: bool,
  ) -> Self {
    if is_closed && (!has_started || fail_if_closed_after_start) {
      Self::FailedToStart
    } else if has_started {
      Self::Started
    } else if !before_deadline {
      Self::TimedOut
    } else {
      Self::DriveNonBlocking
    }
  }

  /// Recheck immediately after delivery. Pause for an idle step or a missing
  /// outcome. Both system handles currently return `Some(delivered)`.
  pub(crate) const fn should_sleep(try_run_outcome: Option<bool>) -> bool {
    !matches!(try_run_outcome, Some(true))
  }

  /// Clamps the pause duration to both the remaining time until `deadline` and
  /// `poll_cap`.
  pub(crate) fn bounded_sleep(remaining: Duration, poll_cap: Duration) -> Duration {
    remaining.min(poll_cap)
  }
}
