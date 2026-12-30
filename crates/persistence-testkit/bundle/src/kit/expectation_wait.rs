// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How long an expectation of a testkit waits for the actors (`TestKitBase.awaitAssert`,
//! `TestKit.scala:329-358`).

use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;

/// Looks for something the actors do, for a limited time.
///
/// The actors of Pekko run on threads of their own: they go on while `awaitAssert` sleeps, and what
/// one of them does takes no time from an assertion about another. Here the thread of the test may
/// have to run them. So it runs them as soon as there is work, and one turn, from one look to the
/// next, costs the time it took but at most one interval. The limit then allows as many looks as in
/// Pekko, however long the actors work, and it is reached even if they never come to rest.
pub(super) struct ExpectationWait<'a> {
  system: &'a WeakActorSystem,
  limit: Duration,
  poll_interval: Duration,
}

impl<'a> ExpectationWait<'a> {
  pub(super) fn new(system: &'a WeakActorSystem, limit: Duration, poll_interval: Duration) -> Self {
    Self { system, limit, poll_interval: poll_interval.max(Duration::from_millis(1)) }
  }

  /// Returns what `look` finds, or `None` when the time is up. The last look comes after the
  /// actors have done what they had to do by then.
  pub(super) fn until<T>(&self, look: impl Fn() -> Option<T>) -> Option<T> {
    let mut left = self.limit;
    loop {
      let turn = Instant::now();
      self.system.run_until_idle();
      let found = look();
      if found.is_some() || left.is_zero() {
        return found;
      }
      self.system.await_envelope(left.min(self.poll_interval));
      left = left.saturating_sub(turn.elapsed().min(self.poll_interval));
    }
  }
}
