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

//! Test-only inspection helpers and leak-regression tests for
//! [`FunctionRefState`].

use super::FunctionRefState;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::FunctionRef;
use crate::kernel::executor::SharedTables;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

impl FunctionRefState {
  /// Returns whether an outside `ActorSystem::watch` watches `target`.
  pub(in super::super::super) fn is_watching_outside(&self, target: &ActorRef) -> bool {
    self
      .watch
      .with(|state| state.outside_watching.iter().any(|watched| SharedTables::same_watch_target(watched, target)))
  }

  /// Returns whether `watcher` is currently listed in `watched_by` (for tests).
  pub(in super::super::super) fn is_watched_by(&self, watcher: &ActorRef) -> bool {
    self.watch.with(|state| state.watched_by.iter().any(|(_, listed)| listed == watcher))
  }
}

#[test]
fn watching_stopped_function_ref_including_self_does_not_leak_state_or_boundary() {
  let mut system = ActorSystem::new("FuncRefNoCycle", Arc::new(ChannelBoundary::new()));
  let first = FunctionRef::new(system.function_ref("first", |_, _| {}));
  let second = FunctionRef::new(system.function_ref("second", |_, _| {}));
  let first_actor = first.as_actor_ref();
  let second_actor = second.as_actor_ref();

  let weak_first_ref = first_actor.downgrade();
  let weak_first_state = Arc::downgrade(first_actor.function_ref_state().expect("first FunctionRefState"));
  let weak_first_boundary = Arc::downgrade(first_actor.boundary().expect("first RoutedBoundary"));
  let weak_second_ref = second_actor.downgrade();
  let weak_second_state = Arc::downgrade(second_actor.function_ref_state().expect("second FunctionRefState"));
  let weak_second_boundary = Arc::downgrade(second_actor.boundary().expect("second RoutedBoundary"));

  system.stop(&first_actor);
  system.stop(&second_actor);
  system.run_until_idle();

  // Self-watch and mutual watch after stop must not create Arc cycles.
  system.function_ref_watch(&first, &first_actor);
  system.function_ref_watch(&first, &second_actor);
  system.function_ref_watch(&second, &first_actor);
  system.run_until_idle();

  drop(first_actor);
  drop(second_actor);
  drop(first);
  drop(second);

  assert!(weak_first_ref.upgrade().is_none(), "stopped self-watched FunctionRef must not leak");
  assert!(weak_first_state.upgrade().is_none(), "stopped self-watched FunctionRefState must not leak");
  assert!(weak_first_boundary.upgrade().is_none(), "stopped self-watched RoutedBoundary must not leak");
  assert!(weak_second_ref.upgrade().is_none(), "stopped mutually-watched FunctionRef must not leak");
  assert!(weak_second_state.upgrade().is_none(), "stopped mutually-watched FunctionRefState must not leak");
  assert!(weak_second_boundary.upgrade().is_none(), "stopped mutually-watched RoutedBoundary must not leak");

  system.terminate();
}
