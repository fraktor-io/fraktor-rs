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

//! The names of unnamed children are drawn from numbers each parent keeps
//! for itself, `$a`, `$b`, and so on (Pekko's `randomName`, #1356). A
//! counter shared by the whole system fails these tests: the second parent
//! would not start at `$a`.

use std::collections::BTreeSet;

use super::*;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::RouterConfig;

use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel_domain::actor::Address;
use std::thread;
fn executor() -> Executor {
  let address = Address::new("pekko", "UnnamedChildNames");
  let root = RootActorPath::new(address);
  Executor::new(ActorPath::from_root(root), Arc::new(ChannelBoundary::new()))
}

fn unnamed_child(executor: &SharedTables, parent: &ActorRef) -> String {
  executor
    .try_spawn_child_from_weak(parent, Props::empty(), None, SupervisorStrategy::default_strategy())
    .expect("the parent takes an unnamed child")
    .path()
    .name()
    .to_string()
}

#[test]
fn each_parent_counts_its_unnamed_children_from_a() {
  let executor = executor();
  let first = executor.try_spawn_user(Props::empty(), Some("first")).unwrap();
  let second = executor.try_spawn_user(Props::empty(), Some("second")).unwrap();

  assert_eq!(unnamed_child(&executor, &first), "$a");
  assert_eq!(unnamed_child(&executor, &first), "$b");
  assert_eq!(unnamed_child(&executor, &second), "$a");
  assert_eq!(unnamed_child(&executor, &first), "$c");
}

#[test]
fn unnamed_top_level_actors_are_numbered_by_the_user_guardian() {
  let executor = executor();
  let named = |actor: ActorRef| actor.path().to_string();

  let first = executor.try_spawn_user(Props::empty(), None).unwrap();
  let second = executor.try_spawn_user(Props::empty(), None).unwrap();

  assert_eq!(named(first), "pekko://UnnamedChildNames/user/$a");
  assert_eq!(named(second), "pekko://UnnamedChildNames/user/$b");
}

#[test]
fn function_references_draw_from_the_numbers_of_the_children() {
  let executor = executor();
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();

  assert_eq!(unnamed_child(&executor, &parent), "$a");
  let function_ref = executor.add_function_ref(&parent, |_, _| {});
  assert_eq!(function_ref.as_actor_ref().path().name(), "$$b");
  assert_eq!(unnamed_child(&executor, &parent), "$c");
}

#[test]
fn a_pool_head_names_its_later_routees_after_its_first_ones() {
  let executor = executor();
  let router = Props::empty().with_router(RouterConfig::new(PoolKind::RoundRobin, 3));
  let head = executor.try_spawn_user(router, Some("pool")).unwrap();
  executor.run_until_idle();

  let first: BTreeSet<String> =
    executor.actor_tree().children_of(&head.path()).iter().map(|routee| routee.path().name().to_string()).collect();
  assert_eq!(first, BTreeSet::from(["$a".to_string(), "$b".to_string(), "$c".to_string()]));
  assert_eq!(executor.spawn_pool_routee(&head, Props::empty()).path().name(), "$d");
}

struct Spawner(Arc<Mutex<Vec<String>>>);

impl Actor for Spawner {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"spawn") => {
        let child = context.actor_of_with_strategy(Props::empty(), SupervisorStrategy::default_strategy());
        self.0.lock().unwrap().push(child.path().name().to_string());
      },
      | Some(&"fail") => panic!("the spawner fails"),
      | _ => {},
    };
    Ok(())
  }
}

/// The numbers belong to the cell, which a restart keeps, so the original
/// goes on counting after a restart (`Children.scala:122-130`).
#[test]
fn a_restart_does_not_count_again_from_a() {
  let mut system =
    ActorSystem::with_failure_catcher("UnnamedChildNames", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
  let names = Arc::new(Mutex::new(Vec::new()));
  let spawner = system.actor_of(Props::new({
    let names = Arc::clone(&names);
    move || Spawner(Arc::clone(&names))
  }));
  for message in ["spawn", "spawn", "fail", "spawn"] {
    spawner.tell(message, system.dead_letters());
    system.run_until_idle();
  }

  assert_eq!(*names.lock().unwrap(), ["$a", "$b", "$c"]);
}

/// A caller outside the parent can create its unnamed children from other
/// threads at the same time; each one is given a name of its own.
#[test]
fn unnamed_children_created_from_several_threads_never_share_a_name() {
  const THREADS: usize = 8;
  const PER_THREAD: usize = 32;
  let executor = executor();
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
  let shared = executor.self_shared().upgrade().expect("the executor is alive");

  let names: Vec<String> = thread::scope(|scope| {
    let workers: Vec<_> = (0..THREADS)
      .map(|_| scope.spawn(|| (0..PER_THREAD).map(|_| unnamed_child(&shared, &parent)).collect::<Vec<_>>()))
      .collect();
    workers.into_iter().flat_map(|worker| worker.join().unwrap()).collect()
  });

  let distinct: BTreeSet<String> = names.iter().cloned().collect();
  let expected: BTreeSet<String> = (0_u64..).take(THREADS * PER_THREAD).map(ChildNames::child_name).collect();
  assert_eq!(names.len(), distinct.len(), "a name was given twice: {names:?}");
  assert_eq!(distinct, expected);
}

/// A parent without an entry of its own keeps its numbers as well, so its
/// unnamed children do not share a name.
#[test]
fn a_function_reference_counts_its_unnamed_children() {
  let executor = executor();
  let owner = executor.try_spawn_user(Props::empty(), Some("owner")).unwrap();
  let function_ref = executor.add_function_ref(&owner, |_, _| {}).as_actor_ref();

  assert_eq!(unnamed_child(&executor, &function_ref), "$a");
  assert_eq!(unnamed_child(&executor, &function_ref), "$b");
}
