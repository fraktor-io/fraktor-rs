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

use portable_atomic::{fence, AtomicBool, Ordering};

#[cfg(test)]
#[path = "settle_attention_test.rs"]
mod tests;

/// Two facts about the end of a system, readable without taking a lock:
/// whether a caller sleeps until the end has moved on, and whether somebody
/// told the system to end. Neither flag follows from the other.
///
/// The caller raises its flag and then looks for what it waits for, and a
/// context makes its change and then reads the flag. One of them has to see
/// what the other did, or the caller sleeps on a signal nobody raises. A lock
/// that both the change and the look take gives that. Without one, only the
/// one order of all `SeqCst` accesses and fences does: the caller's fence
/// follows its flag ([`set_sleepers`](Self::set_sleepers)), and the context
/// makes its change with a `SeqCst` access.
pub(crate) struct SettleAttention {
  /// Whether a caller sleeps until the end has moved on. It falls again when
  /// the last such caller has taken its signal back.
  sleepers: AtomicBool,
  /// Whether somebody told the system to end. It never falls.
  end: AtomicBool,
}

impl SettleAttention {
  /// A system with no waiting end callers, which nobody told to end.
  pub(crate) const fn new() -> Self {
    Self { sleepers: AtomicBool::new(false), end: AtomicBool::new(false) }
  }

  /// Records that somebody told the system to end, before its coordinated
  /// shutdown runs (`ActorSystem.scala:1118-1135`). `/user` takes children until
  /// its own stop begins (`dungeon/Children.scala:313`).
  pub(crate) fn raise_end(&self) {
    self.end.store(true, Ordering::SeqCst);
  }

  /// Returns whether somebody told the system to end.
  pub(crate) fn is_end_raised(&self) -> bool {
    self.end.load(Ordering::SeqCst)
  }

  /// Records whether a caller sleeps until the end of the system has moved
  /// on. Only
  /// [`ReservationTracker`](crate::kernel::dispatch::mailbox::ReservationTracker)
  /// calls this, inside its lock, together with the change to its sleepers.
  ///
  /// The fence puts the flag before all that the caller reads from then on.
  pub(crate) fn set_sleepers(&self, waiting: bool) {
    self.sleepers.store(waiting, Ordering::Release);
    fence(Ordering::SeqCst);
  }

  /// Returns whether a caller sleeps until the end of the system has moved
  /// on. A context asks this after a change that it has made under a lock the
  /// caller's look takes, or with a `SeqCst` access.
  pub(crate) fn has_sleepers(&self) -> bool {
    self.sleepers.load(Ordering::SeqCst)
  }
}
