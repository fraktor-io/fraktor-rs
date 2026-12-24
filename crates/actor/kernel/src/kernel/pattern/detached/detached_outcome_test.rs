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

//! The waker of the one that waits is cloned, dropped and woken only while the lock
//! of the outcome is free, because that is code of the caller.

use std::sync::Arc as StdArc;

use super::DetachedOutcome;
use crate::kernel::sync::Arc;
use crate::kernel::tests::LockProbe;

fn probed() -> (Arc<DetachedOutcome<u32>>, StdArc<LockProbe>) {
  let outcome = Arc::new(DetachedOutcome::new());
  let looked_at = Arc::clone(&outcome);
  (outcome, LockProbe::new(move || looked_at.state.try_with(|_| ()).is_none()))
}

#[test]
fn the_waker_of_a_waiter_is_cloned_dropped_and_woken_outside_the_lock() {
  let (outcome, probe) = probed();
  assert!(outcome.poll(&probe.waker()).is_pending(), "the first poll keeps its waker");
  assert!(outcome.poll(&probe.waker()).is_pending(), "a second poll replaces the first waker");
  outcome.forget_waiter();
  assert!(outcome.poll(&probe.waker()).is_pending(), "a poll after that keeps a waker again");
  outcome.complete(Ok(7));
  assert!(outcome.poll(&probe.waker()).is_ready(), "a poll after the end keeps no waker");
  assert!(probe.calls() >= 12, "every path ran: {}", probe.calls());
  assert_eq!(probe.under_lock(), 0, "a waker was cloned, dropped or woken under the lock");
  assert_eq!(StdArc::strong_count(&probe), 1, "the outcome keeps no waker");
}

#[test]
fn an_abandoned_outcome_lets_go_of_the_waker_outside_the_lock() {
  let (outcome, probe) = probed();
  assert!(outcome.poll(&probe.waker()).is_pending());
  outcome.abandon();
  assert!(outcome.poll(&probe.waker()).is_pending(), "nobody ends abandoned work");
  assert_eq!(probe.under_lock(), 0, "a waker was dropped under the lock");
  assert_eq!(StdArc::strong_count(&probe), 1, "the outcome keeps no waker");
}
