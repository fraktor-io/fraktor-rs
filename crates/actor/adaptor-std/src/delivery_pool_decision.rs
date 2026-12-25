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

//! Pure scheduling decisions for [`DeliveryPool`](crate::deadline) (#163).
//!
//! Mirrors `decidePoolSubmit`, `decidePoolSpawnFailure`, and
//! `shouldRetirePoolWorker` in
//! `crates/actor/adaptor-std/specs/interface/std_deadline_timer_contract.qnt`.

/// Action chosen by the deadline delivery pool when submitting a job or
/// recovering from a worker thread spawn failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeliveryPoolDecision {
  /// At least one idle worker is ready to pick up queued jobs; wake one.
  NotifyIdle,
  /// Every live worker is busy or none exist; spawn an additional worker.
  SpawnWorker,
  /// Worker spawn failed with no live worker remaining; run queued jobs inline.
  RunInline,
  /// Worker spawn failed while at least one live worker remains; wake one.
  NotifyExisting,
  /// The queue is empty; no action is required.
  Done,
}

impl DeliveryPoolDecision {
  /// Decides whether `submit` can wake an idle worker or must spawn a new one.
  #[must_use]
  pub(crate) const fn on_submit(queue_len: usize, idle_workers: usize) -> Self {
    if queue_len == 0 {
      Self::Done
    } else if idle_workers >= queue_len {
      Self::NotifyIdle
    } else {
      Self::SpawnWorker
    }
  }

  /// Decides how to handle queued jobs after a worker spawn fails and
  /// `total_workers` has been rolled back.
  #[must_use]
  pub(crate) const fn on_spawn_failure(queue_len: usize, total_workers: usize) -> Self {
    if queue_len == 0 {
      Self::Done
    } else if total_workers == 0 {
      Self::RunInline
    } else {
      Self::NotifyExisting
    }
  }

  /// Decides whether an idle excess worker may retire after a wait timeout.
  #[must_use]
  pub(crate) const fn should_retire(
    queue_len: usize,
    total_workers: usize,
    min_idle_workers: usize,
    timed_out: bool,
  ) -> bool {
    queue_len == 0 && timed_out && total_workers > min_idle_workers
  }
}
