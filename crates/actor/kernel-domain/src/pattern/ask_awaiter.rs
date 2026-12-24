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

//! The task that awaits an ask through `.await` (#2449).

use super::AwaiterPoll;

/// The task that awaits an ask through `.await`, as the ask's reply slot
/// keeps it.
///
/// An ask has at most one such task: the future that `ask` returns is awaited
/// by value. The slot keeps the waker of the last poll that found the ask
/// pending, and wakes it once when the ask settles. Each transition hands back
/// every waker it lets go of, so that the slot can drop them after releasing
/// its lock: a waker's drop is code the ask does not own.
///
/// Mirrors the `awaiter` of `crates/actor/bundle/specs/interface/ask_await_contract.qnt`.
#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum AskAwaiter<W> {
  /// No task waits: the ask has not been polled, or the future that awaited
  /// it was dropped.
  Idle,
  /// The task of the last poll that found the ask pending.
  Waiting(W),
  /// The ask has settled. A poll reads its result and keeps no waker.
  Settled,
}

impl<W> AskAwaiter<W> {
  /// A poll whose task `waker` wakes. A pending ask keeps `waker` in place of
  /// the one it kept, and hands that one back; a settled ask keeps none.
  ///
  /// The two are not compared with `Waker::will_wake`: the slot copies the
  /// waker before it takes its lock, so a comparison would save no copy, it
  /// would bring a comparison trait into this value, and both wake the same
  /// task.
  ///
  /// Mirrors `pollAwaiter` in `ask_await.qnt`.
  #[must_use]
  pub fn poll(self, waker: W) -> (Self, AwaiterPoll<W>) {
    match self {
      | Self::Idle => (Self::Waiting(waker), AwaiterPoll::Pending(None)),
      | Self::Waiting(replaced) => (Self::Waiting(waker), AwaiterPoll::Pending(Some(replaced))),
      | Self::Settled => (Self::Settled, AwaiterPoll::Ready(waker)),
    }
  }

  /// The ask settles, with a reply, a failure or its timeout. Returns the
  /// waker to wake, if a task waits.
  ///
  /// Mirrors `settleAwaiter` in `ask_await.qnt`.
  #[must_use]
  pub fn settle(self) -> (Self, Option<W>) {
    match self {
      | Self::Waiting(waker) => (Self::Settled, Some(waker)),
      | Self::Idle | Self::Settled => (Self::Settled, None),
    }
  }

  /// The future that awaits the ask is dropped. Returns the waker it kept, if
  /// the ask is pending; the ask itself goes on.
  ///
  /// Mirrors `releaseAwaiter` in `ask_await.qnt`.
  #[must_use]
  pub fn release(self) -> (Self, Option<W>) {
    match self {
      | Self::Waiting(waker) => (Self::Idle, Some(waker)),
      | Self::Idle => (Self::Idle, None),
      | Self::Settled => (Self::Settled, None),
    }
  }
}
