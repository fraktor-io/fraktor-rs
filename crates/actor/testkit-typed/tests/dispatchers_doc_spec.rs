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

//! Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
//! actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/DispatchersDocSpec.scala.
//!
//! The original's `your-dispatcher` is a thread-pool dispatcher of the test
//! kit's config with throughput 1. The port registers it in the test kit's
//! `Dispatchers`, on the executors of the standard boundary, whose threads are
//! named `<system name>-<dispatcher id>-<n>` as on the JVM. The original reads
//! the id of the actor's `Dispatcher`; the port reads the dispatcher from the
//! name of the thread the actor runs on. The port has no `SpawnProtocol` yet,
//! so the test spawns through the test-local [`Spawn`](crate::support::Spawn).

use crate::support::{dispatchers, executors, setup, thread_name, Spawn};
use fraktor_actor_kernel::kernel::dispatch::Throughput;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SYSTEM_NAME: &str = "DispatchersDocSpec";
const YOUR_DISPATCHER: &str = "your-dispatcher";

/// `WhichDispatcher`, answered with the name of the actor's thread.
#[derive(Debug)]
struct WhichDispatcher(ActorRef<String>);

/// `giveMeYourDispatcher`.
fn give_me_your_dispatcher() -> Behavior<WhichDispatcher> {
  Behaviors::receive_message(|WhichDispatcher(reply_to)| {
    reply_to.tell(thread_name());
    Behaviors::same()
  })
}

/// Spawns `give_me_your_dispatcher` through `spawner` with `props` and returns
/// the name of the thread it answers on.
fn thread_of_child(kit: &ActorTestKit, spawner: &ActorRef<Spawn>, name: &str, props: impl Into<Props>) -> String {
  let spawned = kit.create_test_probe::<ActorRef<WhichDispatcher>>();
  spawner.tell(Spawn::new(give_me_your_dispatcher(), name, props, spawned.actor_ref().clone()));
  let probe = kit.create_test_probe::<String>();
  spawned.receive_message().tell(WhichDispatcher(probe.actor_ref().clone()));
  probe.receive_message()
}

fn assert_runs_on(thread: &str, dispatcher: &str) {
  assert!(thread.starts_with(&format!("{SYSTEM_NAME}-{dispatcher}-")), "unexpected thread: {thread}");
}

// "Actor Dispatchers" should "support default and blocking dispatcher"
// (DispatchersDocSpec.scala:97-116).
//
// `SpawnProtocol` makes the original's three children named `default` unique;
// the port names them apart itself.
#[test]
fn actor_dispatchers_should_support_default_and_blocking_dispatcher() {
  let mut kit = ActorTestKit::with_setup(
    SYSTEM_NAME,
    setup(dispatchers().with_executor(YOUR_DISPATCHER, executors(), Throughput::new(1))),
  );
  let actor = kit.spawn(Spawn::spawner());

  assert_runs_on(&thread_of_child(&kit, &actor, "default", Props::empty()), "pekko.actor.default-dispatcher");
  assert_runs_on(
    &thread_of_child(&kit, &actor, "default-1", DispatcherSelector::blocking()),
    "pekko.actor.default-blocking-io-dispatcher",
  );
  assert_runs_on(
    &thread_of_child(&kit, &actor, "default-2", DispatcherSelector::from_config(YOUR_DISPATCHER)),
    YOUR_DISPATCHER,
  );
  kit.shutdown_test_kit();
}
