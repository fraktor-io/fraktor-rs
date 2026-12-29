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
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/DispatchersDocTest.java`.
//!
//! Upstream only compiles its two methods. The port runs them in an actor and
//! reads the dispatcher of each child from the name of its thread,
//! `<system name>-<dispatcher id>-<n>`. Their `context` belongs to an actor on
//! `parent-dispatcher`, so that a child on its parent's dispatcher differs from
//! one on the default dispatcher. Upstream's file loads no config, so the port
//! defines `your-dispatcher` and `my-app.my-special-mailbox` itself. The mailbox
//! holds one message, so that a child on it differs from one on the default
//! mailbox.

mod support {
  mod dispatching;
  #[expect(dead_code, reason = "the module also defines helpers that spawn their own actors")]
  mod mailbox_fill;

  pub(crate) use dispatching::{dispatchers, executors, setup, thread_name};
  pub(crate) use mailbox_fill::define_non_blocking_bounded_mailbox;
}

use std::{
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::dispatch_settings::DispatchSettings,
  dispatch::{Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID},
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use support::{define_non_blocking_bounded_mailbox, dispatchers, executors, setup, thread_name};

const SYSTEM_NAME: &str = "DispatchersDocTest";
const YOUR_DISPATCHER: &str = "your-dispatcher";
const PARENT_DISPATCHER: &str = "parent-dispatcher";
const MY_SPECIAL_MAILBOX: &str = "my-app.my-special-mailbox";

type Children = Vec<ActorRef<String>>;

/// `spawnDispatchers` (DispatchersDocTest.java:22-31).
fn spawn_dispatchers(context: &mut dyn ActorContext<i32>, behavior: Behavior<String>) -> Children {
  vec![
    context.spawn(behavior.clone(), "DefaultDispatcher"),
    context.spawn_with_props(behavior.clone(), "ExplicitDefaultDispatcher", DispatcherSelector::default_dispatcher()),
    context.spawn_with_props(behavior.clone(), "BlockingDispatcher", DispatcherSelector::blocking()),
    context.spawn_with_props(behavior.clone(), "ParentDispatcher", DispatcherSelector::same_as_parent()),
    context.spawn_with_props(behavior, "DispatcherFromConfig", DispatcherSelector::from_config(YOUR_DISPATCHER)),
  ]
}

/// `spawnDispatchersWithInteroperability` (DispatchersDocTest.java:33-54).
///
/// The original's `selector.withMailboxFromConfig(path)` is
/// `Props::from(selector).with_mailbox_from_config(path)`, as a selector is
/// `Props` through `From`.
fn spawn_dispatchers_with_interoperability(
  context: &mut dyn ActorContext<i32>,
  behavior: Behavior<String>,
) -> Children {
  let on = |selector: DispatcherSelector| Props::from(selector).with_mailbox_from_config(MY_SPECIAL_MAILBOX);
  vec![
    context.spawn_with_props(
      behavior.clone(),
      "ExplicitDefaultDispatcher",
      on(DispatcherSelector::default_dispatcher()),
    ),
    context.spawn_with_props(behavior.clone(), "BlockingDispatcher", on(DispatcherSelector::blocking())),
    context.spawn_with_props(behavior.clone(), "ParentDispatcher", on(DispatcherSelector::same_as_parent())),
    context.spawn_with_props(behavior, "DispatcherFromConfig", on(DispatcherSelector::from_config(YOUR_DISPATCHER))),
  ]
}

fn spec_test_kit() -> ActorTestKit {
  let mut settings = DispatchSettings::new();
  define_non_blocking_bounded_mailbox(&mut settings, MY_SPECIAL_MAILBOX, 1);
  let dispatchers = dispatchers().with_executor(YOUR_DISPATCHER, executors(), Throughput::new(1)).with_executor(
    PARENT_DISPATCHER,
    executors(),
    Throughput::new(1),
  );
  ActorTestKit::with_setup(SYSTEM_NAME, setup(dispatchers).with_setup(settings))
}

/// The children that `spawn` spawns in an actor on `parent-dispatcher`.
fn children_of(
  kit: &ActorTestKit,
  spawn: fn(&mut dyn ActorContext<i32>, Behavior<String>) -> Children,
  behavior: Behavior<String>,
) -> Children {
  let spawned = kit.create_test_probe::<Children>();
  let reply_to = spawned.actor_ref().clone();
  let parent: Behavior<i32> = Behaviors::setup(move |context: &mut dyn ActorContext<i32>| {
    reply_to.tell(spawn(context, behavior.clone()));
    Behaviors::empty()
  });
  kit.spawn_with_props(parent, DispatcherSelector::from_config(PARENT_DISPATCHER));
  spawned.receive_message()
}

fn assert_runs_on(thread: &str, dispatcher: &str) {
  assert!(thread.starts_with(&format!("{SYSTEM_NAME}-{dispatcher}-")), "not on {dispatcher}: {thread}");
}

// `spawnDispatchers` (DispatchersDocTest.java:22-31).
#[test]
fn spawn_dispatchers_selects_the_dispatcher_of_each_child() {
  let mut kit = spec_test_kit();
  let threads = kit.create_test_probe::<String>();
  let reply_to = threads.actor_ref().clone();
  let children = children_of(
    &kit,
    spawn_dispatchers,
    Behaviors::receive_message(move |_: String| {
      reply_to.tell(thread_name());
      Behaviors::same()
    }),
  );

  let expected = [
    ("DefaultDispatcher", DEFAULT_DISPATCHER_ID),
    ("ExplicitDefaultDispatcher", DEFAULT_DISPATCHER_ID),
    ("BlockingDispatcher", DEFAULT_BLOCKING_IO_DISPATCHER_ID),
    ("ParentDispatcher", PARENT_DISPATCHER),
    ("DispatcherFromConfig", YOUR_DISPATCHER),
  ];
  assert_eq!(children.len(), expected.len());
  for (child, (name, dispatcher)) in children.iter().zip(expected) {
    assert_eq!(child.path().name(), name);
    child.tell(String::from("which thread?"));
    assert_runs_on(&threads.receive_message(), dispatcher);
  }
  kit.shutdown_test_kit();
}

// `spawnDispatchersWithInteroperability` (DispatchersDocTest.java:33-54).
#[test]
fn spawn_dispatchers_with_interoperability_selects_dispatcher_and_mailbox_of_each_child() {
  let mut kit = spec_test_kit();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(10));
  let dead_letters = kit.create_dead_letter_probe();
  let threads = kit.create_test_probe::<String>();
  let handled = kit.create_test_probe::<String>();
  let (release, gate) = mpsc::channel::<()>();
  let gate = Arc::new(Mutex::new(gate));
  let (threads_ref, handled_ref) = (threads.actor_ref().clone(), handled.actor_ref().clone());
  let children = children_of(
    &kit,
    spawn_dispatchers_with_interoperability,
    Behaviors::receive_message(move |message: String| {
      if message == "block" {
        threads_ref.tell(thread_name());
        gate.lock().expect("lock gate").recv_timeout(timeout).expect("the test releases the actor");
      } else {
        handled_ref.tell(message);
      }
      Behaviors::same()
    }),
  );

  let expected = [
    ("ExplicitDefaultDispatcher", DEFAULT_DISPATCHER_ID),
    ("BlockingDispatcher", DEFAULT_BLOCKING_IO_DISPATCHER_ID),
    ("ParentDispatcher", PARENT_DISPATCHER),
    ("DispatcherFromConfig", YOUR_DISPATCHER),
  ];
  assert_eq!(children.len(), expected.len());
  for (child, (name, dispatcher)) in children.iter().zip(expected) {
    assert_eq!(child.path().name(), name);
    child.tell(String::from("block"));
    assert_runs_on(&threads.receive_message(), dispatcher);
    child.tell(String::from("held"));
    child.tell(String::from("dropped"));
    dead_letters.receive_message();
    release.send(()).expect("the child waits for the release");
    handled.expect_message(String::from("held"));
  }
  handled.expect_no_message();
  kit.shutdown_test_kit();
}
