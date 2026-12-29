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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/DispatcherSelectorTest.java`.
//!
//! Upstream only compiles three calls of the selector factories. The port
//! spawns an actor with each selector and reads the dispatcher from the name of
//! the thread that the actor runs on, `<system name>-<dispatcher id>-<n>`.

mod support {
  mod dispatching;

  pub(crate) use dispatching::{dispatchers, executors, setup, thread_name};
}

use fraktor_actor_kernel::kernel::dispatch::{Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::DispatcherSelector,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use support::{dispatchers, executors, setup, thread_name};

const SYSTEM_NAME: &str = "DispatcherSelectorTest";
const SOME_PATH: &str = "somepath";

/// Tells `threads` the name of the thread that the actor starts on.
fn reports_thread(threads: ActorRef<String>) -> Behavior<()> {
  Behaviors::setup(move |_: &mut dyn ActorContext<()>| {
    threads.tell(thread_name());
    Behaviors::empty()
  })
}

fn assert_runs_on(thread: &str, dispatcher: &str) {
  assert!(thread.starts_with(&format!("{SYSTEM_NAME}-{dispatcher}-")), "unexpected thread: {thread}");
}

// `def`, `conf` and `parent` (DispatcherSelectorTest.java:20-22).
#[test]
fn dispatcher_factories_are_accessible() {
  let def = DispatcherSelector::default_dispatcher();
  let conf = DispatcherSelector::from_config(SOME_PATH);
  let parent = DispatcherSelector::same_as_parent();

  let mut kit = ActorTestKit::with_setup(
    SYSTEM_NAME,
    setup(dispatchers().with_executor(SOME_PATH, executors(), Throughput::new(5))),
  );
  let threads = kit.create_test_probe::<String>();

  kit.spawn_with_props(reports_thread(threads.actor_ref().clone()), def);
  assert_runs_on(&threads.receive_message(), DEFAULT_DISPATCHER_ID);

  kit.spawn_with_props(reports_thread(threads.actor_ref().clone()), conf.clone());
  assert_runs_on(&threads.receive_message(), SOME_PATH);

  // The parent is off the default dispatcher, so that its child can only get there by the selector.
  let child_threads = threads.actor_ref().clone();
  let spawns_child: Behavior<()> = Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    context.spawn_with_props(reports_thread(child_threads.clone()), "child", parent.clone());
    Behaviors::empty()
  });
  kit.spawn_with_props(spawns_child, conf);
  assert_runs_on(&threads.receive_message(), SOME_PATH);
  kit.shutdown_test_kit();
}
