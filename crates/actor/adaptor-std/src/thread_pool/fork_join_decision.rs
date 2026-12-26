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
//! `atFullThrottle`, `defaultMinimumRunnable`, and `effectiveLimit` in
//! `crates/actor/adaptor-std/specs/interface/std_fork_join_blocking_contract.qnt`.
//! `calls_for_worker` and `turn_of` mirror `callsForWorker` and `nextInTurn` in
//! `crates/actor/adaptor-std/specs/impl/std_fork_join_handover_impl.qnt`.

/// The most tasks in a row a worker claims from its own queue while other
/// work waits.
///
/// A task that waits for a worker is behind at most this many local tasks per
/// claim. At the limit a claim reads one hint for each queue, and takes no lock
/// but that of the queue it chooses. A larger limit would save little and
/// lengthen the wait.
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

/// The most workers a pool of `parallelism` may have while `blocked` of them
/// are inside a managed blocking section.
///
/// Mirrors `fork-join-executor.maximum-pool-size` and `minimum-runnable`
/// (`reference.conf:492-514`): the limit is `parallelism` while no worker is
/// blocked or `minimum_runnable` is `0`. Otherwise it is
/// `max(parallelism, blocked + min(minimum_runnable, parallelism))`, but at most
/// `max_pool_size`. The sum saturates, so it cannot overflow for any `usize`
/// inputs.
#[must_use]
pub(super) const fn effective_limit(
  parallelism: usize,
  max_pool_size: usize,
  minimum_runnable: usize,
  blocked: usize,
) -> usize {
  let runnable = if minimum_runnable < parallelism { minimum_runnable } else { parallelism };
  if blocked == 0 || runnable == 0 {
    return parallelism;
  }
  let wanted = blocked.saturating_add(runnable);
  let target = if wanted < parallelism { parallelism } else { wanted };
  if target < max_pool_size {
    target
  } else {
    max_pool_size
  }
}

/// The largest count that a packed [`PoolView`] can show.
const COUNT_MAX: usize = 0x7fff;
/// One more than [`COUNT_MAX`]: a count has 15 bits.
const COUNT_LIMIT: u64 = 0x8000;

// The places in a packed view. The sleeping workers have the lowest one.
const SIGNALLED: u64 = 0x8000;
const STARTING: u64 = 0x4000_0000;
const UNSPAWNED: u64 = 0x2000_0000_0000;
const LOOKING: u64 = 0x1000_0000_0000_0000;
const CLOSED: u64 = 0x2000_0000_0000_0000;
const SURPLUS: u64 = 0x4000_0000_0000_0000;
const FULL: u64 = 0x8000_0000_0000_0000;

/// The workers a submission can count on or call for, and the flags of the
/// pool, as of one moment.
#[derive(Clone, Copy)]
pub(super) struct PoolView {
  pub(super) asleep: usize,
  pub(super) signalled: usize,
  pub(super) starting: usize,
  pub(super) unspawned: usize,
  /// A worker holds the pool's lock and goes through the queues.
  pub(super) looking: bool,
  pub(super) closed: bool,
  /// The pool has a worker too many.
  pub(super) surplus: bool,
  /// As many workers are active as the pool's `parallelism`.
  pub(super) full: bool,
}

/// Packs `view` into one word. A count that does not fit is shown as the
/// largest one that does. That can only make [`calls_for_worker`] say yes too
/// often, and the pool's lock then gives the exact answer.
#[must_use]
pub(super) const fn pack(view: &PoolView) -> u64 {
  shown(view.asleep)
    + shown(view.signalled) * SIGNALLED
    + shown(view.starting) * STARTING
    + shown(view.unspawned) * UNSPAWNED
    + flag(view.looking, LOOKING)
    + flag(view.closed, CLOSED)
    + flag(view.surplus, SURPLUS)
    + flag(view.full, FULL)
}

const fn shown(count: usize) -> u64 {
  if count < COUNT_MAX {
    count as u64
  } else {
    COUNT_MAX as u64
  }
}

const fn flag(set: bool, place: u64) -> u64 {
  if set {
    place
  } else {
    0
  }
}

/// The view that `word` shows.
#[must_use]
pub(super) const fn unpack(word: u64) -> PoolView {
  PoolView {
    asleep: count_at(word, 1),
    signalled: count_at(word, SIGNALLED),
    starting: count_at(word, STARTING),
    unspawned: count_at(word, UNSPAWNED),
    looking: flag_at(word, LOOKING),
    closed: flag_at(word, CLOSED),
    surplus: flag_at(word, SURPLUS),
    full: flag_at(word, FULL),
  }
}

const fn count_at(word: u64, place: u64) -> usize {
  (word / place % COUNT_LIMIT) as usize
}

const fn flag_at(word: u64, place: u64) -> bool {
  word / place % 2 == 1
}

/// Whether a submission that leaves `waiting` tasks in its queue has to go to
/// the pool's lock: a worker may be about to sleep, or one more can be woken or
/// started for these tasks.
#[must_use]
pub(super) const fn calls_for_worker(view: &PoolView, waiting: usize) -> bool {
  view.looking
    || wakes_peer(waiting, view.asleep, view.signalled)
    || spawns_worker(waiting, view.asleep, view.signalled, view.starting, view.unspawned)
}

/// The place of the worker `peer` among those whose tasks are equally old, for
/// a worker that last took a task from `served`. The smallest place comes first,
/// so the workers after `served` go before the ones up to it.
#[must_use]
pub(super) const fn turn_of(peer: usize, served: usize) -> (bool, usize) {
  (peer <= served, peer)
}
