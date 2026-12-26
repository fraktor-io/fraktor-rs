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

//! The scheduling decisions of a [`ForkJoinExecutor`](super::ForkJoinExecutor)
//! (#118).
//!
//! Mirrors `wakesPeer`, `prefersLocal`, and `nextStreak` in
//! `crates/actor/adaptor-std/specs/impl/std_fork_join_executor_impl.qnt`, and
//! `atFullThrottle` and `defaultMinimumRunnable` in
//! `crates/actor/adaptor-std/specs/interface/std_fork_join_blocking_contract.qnt`.

/// The most tasks in a row a worker claims from its own queue while other
/// work waits.
///
/// A task that waits for a worker is behind at most this many local tasks per
/// claim. The check costs no lock of its own, so a larger limit would save
/// nothing and only lengthen the wait.
pub(super) const LOCAL_CLAIM_CAP: usize = 3;

/// Whether to signal a sleeping worker, given the tasks that wait, the
/// workers that sleep, and the signals no worker has answered yet.
///
/// Every task that waits gets a signal of its own while workers sleep, so a
/// burst wakes as many workers as it can use, and the worker that answers has
/// nobody to wake. A signal left over from a task another worker took serves
/// the next task.
#[must_use]
pub(super) const fn wakes_peer(pending: usize, asleep: usize, signalled: usize) -> bool {
  asleep > 0 && signalled < pending
}

/// Whether to lazily start a new worker thread on an unspawned slot, given
/// the tasks that wait, the sleeping workers, the unanswered signals, the
/// threads already starting, and the unspawned slots.
///
/// Mirrors `signal` in
/// `crates/actor/adaptor-std/specs/impl/std_fork_join_executor_impl.qnt` when
/// no worker is asleep (`asleep == 0`) and a `Gone` slot exists. Written
/// without `signalled + starting` addition so it cannot overflow for any
/// `usize` inputs.
#[must_use]
pub(super) const fn spawns_worker(
  pending: usize,
  asleep: usize,
  signalled: usize,
  starting: usize,
  unspawned: usize,
) -> bool {
  asleep == 0 && unspawned > 0 && signalled < pending && starting < pending - signalled
}

/// Whether a worker claims from its own queue rather than the oldest task of
/// the others, given the tasks in its own queue, the tasks elsewhere, and how
/// many it claimed from its own queue in a row.
#[must_use]
pub(super) const fn prefers_local(own: usize, foreign: usize, streak: usize) -> bool {
  own > 0 && (foreign == 0 || streak < LOCAL_CLAIM_CAP)
}

/// The local claims in a row after one more claim, counted up to the cap.
#[must_use]
pub(super) const fn next_streak(streak: usize, from_local: bool) -> usize {
  if !from_local {
    0
  } else if streak < LOCAL_CLAIM_CAP {
    streak + 1
  } else {
    LOCAL_CLAIM_CAP
  }
}

/// Whether as many workers are active as the pool's `parallelism`, given the
/// workers that have come for a task, those inside a managed blocking section,
/// and those that sleep.
///
/// Mirrors `PekkoForkJoinPool.atFullThrottle`
/// (`ForkJoinExecutorConfigurator.scala:72`). Written as differences so that it
/// cannot overflow for any `usize` inputs.
#[must_use]
pub(super) const fn at_full_throttle(arrived: usize, blocked: usize, asleep: usize, parallelism: usize) -> bool {
  arrived >= blocked && arrived - blocked >= asleep && arrived - blocked - asleep >= parallelism
}

/// The runnable workers a pool of `parallelism` maintains when its
/// configuration names no number.
///
/// Mirrors `ForkJoinExecutorConfigurator.resolveMinimumRunnable`
/// (`ForkJoinExecutorConfigurator.scala:39-45`) for the default of `-1`
/// (`reference.conf:514`) on a current JDK (25 or later).
#[must_use]
pub(super) const fn default_minimum_runnable(parallelism: usize) -> usize {
  let half = parallelism / 2;
  if half < 1 {
    1
  } else if half > 8 {
    8
  } else {
    half
  }
}
