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

//! Pure decision for per-actor `CallingThreadDispatcher` locking (#1224, #2179).

/// Action chosen for a caller entering a `CallingThreadDispatcher` actor's mailbox.
///
/// Mirrors `CallingThreadDispatcher.runQueue`
/// (`testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:310-336`)
/// and `decideCallingThreadLock` in
/// `crates/actor/kernel/specs/interface/parallel_executor_lifecycle_contract.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CallingThreadLockDecision {
  /// The current thread already holds this actor's `ctdLock`; enqueue only so the outer frame
  /// drains the mailbox without deadlocking.
  EnqueueOnly,
  /// The actor's `ctdLock` is free and work is pending; acquire it and process on the sender
  /// thread.
  AcquireAndProcess,
  /// Another thread holds this actor's `ctdLock` and work is pending; wait briefly and retry.
  WaitAndRetry,
  /// No pending work remains for this actor.
  Done,
}

impl CallingThreadLockDecision {
  /// Decides how a caller handles an actor's per-actor `ctdLock`.
  ///
  /// - `is_held_by_current`: whether the calling thread already holds this actor's `ctdLock`.
  /// - `is_free`: whether this actor's `ctdLock` is currently unheld.
  /// - `has_work`: whether the actor's mailbox still has messages or system messages.
  #[must_use]
  pub const fn decide(is_held_by_current: bool, is_free: bool, has_work: bool) -> Self {
    if is_held_by_current {
      Self::EnqueueOnly
    } else if !has_work {
      Self::Done
    } else if is_free {
      Self::AcquireAndProcess
    } else {
      Self::WaitAndRetry
    }
  }
}
