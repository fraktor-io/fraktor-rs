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

use fraktor_actor_kernel::kernel::{actor::actor_system::WeakActorSystem, drop_one_by_one::DropOneByOne};
use fraktor_persistence_domain::ExpectationBudget;

/// Looks for something the actors do, for a limited time.
///
/// The actors of Pekko run on threads of their own: they go on while `awaitAssert` sleeps, and what
/// one of them does takes no time from an assertion about another. Here the thread of the test may
/// have to run them. So it runs them as soon as there is work, and [`ExpectationBudget`] decides what
/// one turn, from one look to the next, costs. The limit then allows as many looks as in Pekko,
/// however long the actors work, and it is reached even if they never come to rest.
pub(super) struct ExpectationWait<'a> {
  system: &'a WeakActorSystem,
  budget: ExpectationBudget,
}

impl<'a> ExpectationWait<'a> {
  pub(super) fn new(system: &'a WeakActorSystem, limit: Duration, poll_interval: Duration) -> Self {
    Self { system, budget: ExpectationBudget::new(nanos(limit), nanos(poll_interval)) }
  }

  /// Returns what `look` finds, or `None` when the time is up. The last look comes after the
  /// actors have done what they had to do by then.
  pub(super) fn until<T>(&self, look: impl Fn() -> Option<T>) -> DropOneByOne<Option<T>> {
    let mut budget = self.budget;
    loop {
      let turn = Instant::now();
      self.system.run_until_idle();
      let found = DropOneByOne(look());
      if found.is_some() || budget.is_used_up() {
        return found;
      }
      self.system.await_envelope(Duration::from_nanos(budget.next_wait()));
      budget = budget.after_turn(nanos(turn.elapsed()));
    }
  }
}

/// The nanoseconds of `time`. More than fit into 64 bits, about 584 years, count as that many.
fn nanos(time: Duration) -> u64 {
  u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}
