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

//! Pure decision for how many workers an executor starts.

use super::WorkerCountInput;

/// How many workers an executor with a fixed number of them starts.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WorkerCountDecision {
  /// Start this many workers.
  Start(usize),
  /// Refuse the settings, which ask for a pool that never has a thread.
  Refuse,
}

impl WorkerCountDecision {
  /// Decides by the size that the settings ask for, but never above the limit.
  ///
  /// - A parallelism goes before the sizes of a thread pool. One of 0 counts as 1.
  /// - A thread pool gets a worker for each core thread. One with a core of 0 runs
  ///   its tasks on one thread, and is refused when its maximum is 0 too
  ///   (`AbstractDispatcher.scala:527-537`, `582-593`). Mirrors `capacityOf` and
  ///   `refusesZeroMaxPool` in
  ///   `crates/actor/adaptor-std/specs/interface/std_thread_pool_factory_contract.qnt`.
  #[must_use]
  pub const fn decide(input: WorkerCountInput) -> Self {
    let asked = match (input.parallelism, input.core_pool_size, input.max_pool_size) {
      | (Some(threads), _, _) | (None, Some(threads), None) => threads,
      | (None, Some(0), Some(0)) => return Self::Refuse,
      | (None, Some(core), Some(_)) => core,
      | (None, None, _) => input.own_size,
    };
    let workers = if asked == 0 { 1 } else { asked };
    Self::Start(if workers < input.limit { workers } else { input.limit })
  }
}
