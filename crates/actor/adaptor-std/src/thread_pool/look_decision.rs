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

//! What a thread of a thread pool does after a look at the queue.

/// Pure decision returned by
/// [`ThreadCount::decide_look`](super::thread_pool_decision::ThreadCount::decide_look).
///
/// Mirrors `lookOutcome` in
/// `crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt` (#2629).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LookDecision {
  /// Run the oldest task of the queue.
  Run,
  /// End the thread.
  End,
  /// Sleep until there is something to do, or the keep-alive time is over.
  SleepForKeepAlive,
  /// Sleep until there is something to do.
  Sleep,
}
