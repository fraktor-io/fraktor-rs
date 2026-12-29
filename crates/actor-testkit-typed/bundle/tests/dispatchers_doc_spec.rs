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
//! the id of the `Dispatcher` that an actor answers with. A [`TaskExecutor`]
//! has no id, so the port runs a task on it and reads the dispatcher from the
//! name of the thread. The port has no `SpawnProtocol` yet, so the test spawns
//! through the test-local [`Spawn`](crate::support::Spawn).

use std::{fmt, sync::Arc};

use crate::support::{dispatchers, executors, setup, thread_name, Spawn};
use fraktor_actor_kernel::kernel::{actor::scheduler::TaskExecutor, dispatch::Throughput};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SYSTEM_NAME: &str = "DispatchersDocSpec";
const YOUR_DISPATCHER: &str = "your-dispatcher";

/// `WhichDispatcher`, answered with the execution context of the actor.
#[derive(Debug)]
struct WhichDispatcher(ActorRef<Dispatcher>);

/// The execution context of an actor.
struct Dispatcher(Arc<dyn TaskExecutor>);

impl fmt::Debug for Dispatcher {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("Dispatcher")
  }
}

/// `giveMeYourDispatcher`.
fn give_me_your_dispatcher() -> Behavior<WhichDispatcher> {
  Behaviors::receive(|ctx: &mut dyn ActorContext<WhichDispatcher>, WhichDispatcher(reply_to)| {
    reply_to.tell(Dispatcher(ctx.execution_context()));
    Behaviors::same()
  })
}

/// Spawns `give_me_your_dispatcher` through `spawner` with `props`, and returns
/// the name of a thread of the dispatcher that the child answers with.
fn thread_of_child(kit: &ActorTestKit, spawner: &ActorRef<Spawn>, name: &str, props: impl Into<Props>) -> String {
  let spawned = kit.create_test_probe::<ActorRef<WhichDispatcher>>();
  spawner.tell(Spawn::new(give_me_your_dispatcher(), name, props, spawned.actor_ref().clone()));
  let probe = kit.create_test_probe::<Dispatcher>();
  spawned.receive_message().tell(WhichDispatcher(probe.actor_ref().clone()));
  let Dispatcher(dispatcher) = probe.receive_message();
  let thread = kit.create_test_probe::<String>();
  let reply_to = thread.actor_ref().clone();
  dispatcher.execute(Box::new(move || reply_to.tell(thread_name()))).expect("the executor takes the task");
  thread.receive_message()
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
