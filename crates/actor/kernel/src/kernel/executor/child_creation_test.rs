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

//! What a parent refuses when it creates a child, whether the child is named
//! or not (`Children.makeChild` checks both the same way), and when a child
//! that was created does not start.

use super::pooled_ticket_test::Counter;
use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::supervision::{RestartLimit, RestartWindow};
use crate::kernel::executor::noop_boundary::NoOpBoundary;
use fraktor_actor_kernel_domain::actor::Address;
use std::panic::catch_unwind;

type Create = fn(&SharedTables, &ActorRef, SupervisorStrategy) -> ActorRef;
type MakeParent = fn() -> (Executor, ActorRef);

const UNNAMED: (&str, Create) =
  ("unnamed", |tables, parent, strategy| tables.spawn_child(parent, Props::empty(), None, strategy));
const NAMED: (&str, Create) =
  ("named", |tables, parent, strategy| tables.spawn_child(parent, Props::empty(), Some("late"), strategy));
const ANONYMOUS: (&str, Create) =
  ("anonymous", |tables, parent, _| tables.spawn_anonymous_child(parent, Props::empty()));

fn executor_on(boundary: Arc<dyn ShardBoundary>) -> Executor {
  Executor::new(ActorPath::from_root(RootActorPath::new(Address::new("pekko", "ChildCreation"))), boundary)
}

/// Returns what the creation panicked with, after it left no child behind.
fn refusal(executor: &Executor, parent: &ActorRef, create: Create, strategy: SupervisorStrategy) -> Option<String> {
  let children = || executor.actor_tree().children_of(&parent.path());
  let before = children();
  let refused = catch_unwind(std_panic::AssertUnwindSafe(|| create(executor, parent, strategy)));
  assert_eq!(children(), before, "a refused child is in the tree");
  let payload = refused.err()?;
  payload.downcast_ref::<String>().cloned().or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string))
}

fn stopping_actor() -> (Executor, ActorRef) {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
  executor.spawn_child(&parent, Props::empty(), Some("child"), SupervisorStrategy::default_strategy());
  executor.run_until_idle();
  executor.stop(&parent);
  // The parent takes its `Terminate` and waits for the child, which has not run.
  run_popped_task(&executor, ManualExecutor::pop(&executor.manual).unwrap());
  assert!(!executor.is_actor_terminated(&parent));
  (executor, parent)
}

fn user_guardian_that_is_down() -> (Executor, ActorRef) {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  executor.try_spawn_user(Props::empty(), Some("child")).unwrap();
  executor.run_until_idle();
  executor.stop_user_guardian();
  let user = executor.user_guardian().clone();
  assert!(executor.guardian_is_down(&user) && !executor.is_terminated());
  (executor, user)
}

fn actor_of_an_ended_system() -> (Executor, ActorRef) {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
  executor.run_until_idle();
  end_now(&executor);
  assert!(executor.is_terminated());
  (executor, parent)
}

#[test]
fn a_parent_that_ends_refuses_every_child() {
  let parents: [(&str, MakeParent); 3] = [
    ("a stopping actor", stopping_actor),
    ("the user guardian that is down", user_guardian_that_is_down),
    ("an actor of an ended system", actor_of_an_ended_system),
  ];
  for (parent_name, make_parent) in parents {
    for (child_name, create) in [UNNAMED, NAMED, ANONYMOUS] {
      let (executor, parent) = make_parent();
      let refusal = refusal(&executor, &parent, create, SupervisorStrategy::default_strategy());
      assert_eq!(refusal.as_deref(), Some(TERMINATED_MESSAGE), "{parent_name}, {child_name} child");
    }
  }
}

#[test]
fn a_finite_restart_window_needs_a_clock_for_every_child() {
  for (child_name, create) in [UNNAMED, NAMED] {
    let executor = executor_on(Arc::new(NoOpBoundary));
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    let windowed =
      SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(Duration::from_secs(1)));
    let refusal = refusal(&executor, &parent, create, windowed);
    assert_eq!(refusal.as_deref(), Some("a finite restart window needs a monotonic clock"), "{child_name} child");
  }
}

/// Another thread can stop an actor after its registration and before its
/// `Create` is queued, and an outside caller can have made a child below it by
/// then. The actor waits for that child when `Create` comes, so it never starts.
#[test]
fn an_actor_that_already_waits_for_its_children_does_not_start() {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  let parent = executor.try_spawn_user(Props::empty(), None).unwrap();
  let starts = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&starts);
  let props = Props::new(move || {
    counted.fetch_add(1, Ordering::SeqCst);
    Counter(Arc::clone(&counted))
  });
  let actor = executor.spawn_child(&parent, props, None, SupervisorStrategy::default_strategy());
  executor.spawn_child(&actor, Props::empty(), None, SupervisorStrategy::default_strategy());

  assert!(executor.stop_children_and_wait(&actor, WaitReason::Termination));
  executor.run_until_idle();

  assert_eq!(starts.load(Ordering::SeqCst), 0, "the actor started while it waited");
  assert!(executor.is_actor_terminated(&actor), "the actor did not end after its child");
}
