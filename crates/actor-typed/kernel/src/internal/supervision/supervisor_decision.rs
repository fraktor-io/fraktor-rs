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

//! Pure restart-limit, backoff-delay, and log-level decisions for typed
//! supervision (`Supervision.scala:298-445`).

/// Pure decision produced by typed supervision on a start or runtime failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SupervisorDecision {
  /// Propagate the failure to the parent (stopping this actor).
  Propagate,
  /// Return `Behavior::failed` (used when `BackoffSupervisorStrategy` exhausts
  /// `max_restarts`).
  FailStopped,
  /// Prepare a restart without sending `PreRestart` (startup failure).
  PrepareRestart,
  /// Send `PreRestart` to the active behavior, then prepare a restart.
  SignalPreRestartAndPrepare,
}

impl SupervisorDecision {
  /// Decides how `RestartSupervisor` reacts when the first start of the
  /// wrapped behavior fails (`handleExceptionOnStart`, `Supervision.scala:298-315`).
  ///
  /// For plain `Restart` (`is_backoff == false`):
  /// - Unlimited restarts (`max_restarts == None`) propagate immediately, as a restart would likely loop forever.
  /// - A finite limit `Some(m)` propagates when `count + 1 >= m` and the deadline has time left (a supervisor with no
  ///   deadline yet has time left), so `with_limit(1, ..)` stops at the first start failure.
  /// - Otherwise prepares a restart.
  ///
  /// For `Backoff` (`is_backoff == true`): always prepares a backoff restart;
  /// the limit is decided when a scheduled restart fails
  /// ([`decide_restart_on_failure`](Self::decide_restart_on_failure)).
  pub(crate) fn decide_restart_on_start(
    is_backoff: bool,
    max_restarts: Option<u32>,
    count: u32,
    deadline_has_time_left: bool,
  ) -> Self {
    if is_backoff {
      return Self::PrepareRestart;
    }
    match max_restarts {
      | None => Self::Propagate,
      | Some(limit) => {
        if deadline_has_time_left && count.saturating_add(1) >= limit {
          Self::Propagate
        } else {
          Self::PrepareRestart
        }
      },
    }
  }

  /// Decides how `RestartSupervisor` reacts when handling a message or signal
  /// fails (`Supervision.scala:317-355`).
  pub(crate) fn decide_restart_on_failure(
    is_backoff: bool,
    max_restarts: Option<u32>,
    count: u32,
    deadline_has_time_left: bool,
  ) -> Self {
    match max_restarts {
      | Some(0) => {
        if is_backoff {
          Self::FailStopped
        } else {
          Self::Propagate
        }
      },
      | Some(limit) if deadline_has_time_left && count >= limit => {
        if is_backoff {
          Self::FailStopped
        } else {
          Self::Propagate
        }
      },
      | _ => Self::SignalPreRestartAndPrepare,
    }
  }

  /// Decides how a plain `Restart` reacts when the behavior fails to start
  /// again inside a synchronous chain of restarts, where the restart follows
  /// its failure in the same call with no child to wait for.
  ///
  /// - Unlimited restarts (`max_restarts == None`) propagate, as on the first start (`Supervision.scala:305-306`):
  ///   restarting would recurse on the same stack without end, which Pekko ends with a fatal `StackOverflowError`
  ///   that Rust cannot catch.
  /// - A finite limit propagates once `count >= limit`, keeping the window open (`Supervision.scala:339`).
  /// - Otherwise signals `PreRestart` and prepares a restart.
  pub(crate) fn decide_restart_on_chained_start(max_restarts: Option<u32>, count: u32) -> Self {
    match max_restarts {
      | None => Self::Propagate,
      | Some(limit) => Self::decide_restart_on_failure(false, Some(limit), count, true),
    }
  }

  /// Updates the restart counter when preparing a restart
  /// (`Supervision.scala:357-368`).
  pub(crate) fn update_restart_count(is_backoff: bool, count: u32, deadline_has_time_left: bool) -> u32 {
    if is_backoff || deadline_has_time_left {
      count.saturating_add(1)
    } else {
      1
    }
  }

  /// Computes the deterministic base exponential backoff delay in nanoseconds,
  /// clamped to `[min_nanos, max_nanos]` without overflow (`Supervision.scala:435-445`).
  pub(crate) fn capped_exponential_backoff_nanos(restart_count: u32, min_nanos: u64, max_nanos: u64) -> u64 {
    if min_nanos >= max_nanos {
      return min_nanos;
    }
    let mut delay = min_nanos;
    let steps = if restart_count > 63 { 63 } else { restart_count };
    let mut i: u32 = 0;
    while i < steps {
      let doubled = delay.saturating_add(delay);
      if doubled >= max_nanos {
        return max_nanos;
      }
      delay = doubled;
      i += 1;
    }
    delay
  }

  /// Selects the backoff log level (`Supervision.scala:111-116`): returns
  /// `critical` once `error_count > critical_after`, otherwise `normal`.
  pub(crate) fn select_backoff_log_level(error_count: u32, critical_after: u32, normal: u8, critical: u8) -> u8 {
    if error_count > critical_after {
      critical
    } else {
      normal
    }
  }
}
