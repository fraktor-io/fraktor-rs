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

use core::time::Duration;
use std::vec::Vec;

use fraktor_actor_kernel_domain::actor::Address;

use super::LookRequest;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::executor::{Executor, SharedTables};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

fn note(shared: &SharedTables, at: Duration) -> LookRequest<'_> {
  let noted = shared
    .inner
    .with(|state| state.request_look(Duration::ZERO, at, shared.scheduler.wheel().expect("the system has a wheel")));
  noted.expect("no booked look comes by then")
}

/// Counts the looks that wait on the scheduler. Each holds the system weakly
/// until it has run or was cancelled.
fn waiting(shared: &Arc<SharedTables>, before: usize) -> usize {
  Arc::weak_count(shared) - before
}

#[test]
fn a_look_that_was_replaced_does_not_wait_on_the_scheduler() {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "ReplacedLook")));
  let executor = Executor::new(root, Arc::new(ChannelBoundary::new()));
  let shared = executor.shared_arc();
  let before = Arc::weak_count(&shared);

  shared.book_look(note(&shared, Duration::from_secs(30)));
  assert_eq!(waiting(&shared, before), 1);
  shared.book_look(note(&shared, Duration::from_secs(20)));
  assert_eq!(waiting(&shared, before), 1, "an earlier look cancels the booked one");

  // The thread that noted the first of these comes to the scheduler last.
  let mut noted: Vec<_> = [10, 5].map(|at| note(&shared, Duration::from_secs(at))).into();
  while let Some(request) = noted.pop() {
    shared.book_look(request);
  }
  assert_eq!(waiting(&shared, before), 1, "a thread that comes back late cancels its own look");
}
