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

//! Pure outcome of deciding how to handle a submitted task under the pool's lock.

/// Pure decision returned by
/// [`ThreadCount::decide_submit`](super::thread_pool_decision::ThreadCount::decide_submit).
///
/// Mirrors `boundedSubmitOutcome` in
/// `crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt` (#2399).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SubmitDecision {
  /// The pool is shut down; reject the task.
  Rejected,
  /// Start a new worker thread (below `core`, empty pool, or full bounded queue below `max_pool`).
  StartThread,
  /// Push the task onto the queue.
  Queue,
  /// Bounded queue and `max_pool` are both full; run the task on the calling thread.
  RunOnCaller,
}
