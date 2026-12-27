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

//! How a [`ThreadPoolExecutor`](super::ThreadPoolExecutor) counts its threads,
//! and what it decides from that (#2399).
//!
//! Mirrors `growWith`, `runsTask`, `looks`, `panics`, `mayExpire`, `isFull`,
//! `lookOutcome`, and `boundedSubmitOutcome` in
//! `crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt`.

use super::{look_decision::LookDecision, submit_decision::SubmitDecision};

/// The threads of a pool, and how many of them are vacant. A vacant thread runs
/// no task: it has just started, or it waits for a task.
///
/// Every change happens under the lock of the pool. A pool counts a thread before
/// it lets the lock go, so nobody meets a thread that is not counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ThreadCount {
  size: usize,
  vacant: usize,
}

impl ThreadCount {
  /// The count of a pool that has started no thread.
  pub(super) const NONE: Self = Self { size: 0, vacant: 0 };

  /// Counts a new thread, which has not begun a task yet.
  #[must_use]
  pub(super) const fn added(self) -> Self {
    Self { size: self.size + 1, vacant: self.vacant + 1 }
  }

  /// Counts a vacant thread that begins a task.
  #[must_use]
  pub(super) const fn occupied(self) -> Self {
    Self { size: self.size, vacant: self.vacant - 1 }
  }

  /// Counts a thread whose task has ended, or the one that takes the place of a
  /// thread whose task panicked.
  #[must_use]
  pub(super) const fn vacated(self) -> Self {
    Self { size: self.size, vacant: self.vacant + 1 }
  }

  /// Counts a vacant thread that ends.
  #[must_use]
  pub(super) const fn removed(self) -> Self {
    Self { size: self.size - 1, vacant: self.vacant - 1 }
  }

  /// Whether every thread runs a task, as `getActiveCount >= getPoolSize` tells
  /// (`AbstractDispatcher.scala:535`). It is true of a pool without threads.
  #[must_use]
  pub(super) const fn is_full(self) -> bool {
    self.vacant == 0
  }

  /// Whether an idle thread may end, given the number of threads the pool keeps
  /// for its tasks and whether those time out too.
  #[must_use]
  pub(super) const fn may_expire(self, core: usize, core_timeout: bool) -> bool {
    core_timeout || self.size > core
  }

  /// Decides what a vacant thread does that looks for a task. `waits` says whether a
  /// task is in the queue, and `timed_out` whether the thread slept as long as it may.
  #[must_use]
  pub(super) const fn decide_look(
    self,
    waits: bool,
    shutdown: bool,
    timed_out: bool,
    core: usize,
    core_timeout: bool,
  ) -> LookDecision {
    if waits {
      return LookDecision::Run;
    }
    let may_expire = self.may_expire(core, core_timeout);
    if shutdown || (timed_out && may_expire) {
      return LookDecision::End;
    }
    if may_expire {
      LookDecision::SleepForKeepAlive
    } else {
      LookDecision::Sleep
    }
  }

  /// Decides how to handle a submitted task under the pool's lock.
  ///
  /// Below the core a task gets a thread of its own. After that it goes to the queue,
  /// where a pool without a thread starts one for it, because nothing else would run it.
  ///
  /// Mirrors `boundedSubmitOutcome` in
  /// `crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt` (#2399),
  /// matching Pekko's `ThreadPoolExecutorConfigurator` and
  /// `SaneRejectedExecutionHandler` (`AbstractDispatcher.scala:567-593`,
  /// `ThreadPoolBuilder.scala:316-321`).
  #[must_use]
  pub(super) const fn decide_submit(
    self,
    shutdown: bool,
    core: usize,
    max_pool: usize,
    queued: usize,
    queue_cap: Option<usize>,
  ) -> SubmitDecision {
    if shutdown {
      return SubmitDecision::Rejected;
    }
    if self.size < core {
      return SubmitDecision::StartThread;
    }
    let has_room = match queue_cap {
      | None => true,
      | Some(cap) => queued < cap,
    };
    if has_room {
      return if self.size == 0 { SubmitDecision::QueueAndStartThread } else { SubmitDecision::Queue };
    }
    if self.size < max_pool {
      return SubmitDecision::StartThread;
    }
    SubmitDecision::RunOnCaller
  }
}
