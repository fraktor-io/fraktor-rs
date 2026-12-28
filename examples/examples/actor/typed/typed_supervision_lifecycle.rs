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

//! Place child creation inside or outside a restart supervisor to control the child's lifetime.
//! Observe `PreRestart` before the new behavior starts and `PostStop` when the actor stops.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala`
//! (`#restart-stop-children`, `#restart-keep-children`, `#restart-PreRestart-signal`).
//!
//! The actors live in `fraktor_examples::typed_supervision_lifecycle`, so this example and its
//! tests run the same code.
//!
//! Run with `cargo run -p fraktor-examples --example typed_supervision_lifecycle`.

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_examples::{
  run_example,
  typed_supervision_lifecycle::{
    parent_that_keeps_children, parent_that_recreates_children, ChildCommand, Fail, ParentEvent,
  },
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

fn started_child(events: &TestProbe<ParentEvent>) -> ActorRef<ChildCommand> {
  let ParentEvent::Started(child) = events.receive_message() else {
    panic!("expected the parent to start");
  };
  child
}

fn read_count(child: &ActorRef<ChildCommand>, replies: &TestProbe<u64>) -> u64 {
  child.tell(ChildCommand::Read(replies.actor_ref().clone()));
  replies.receive_message()
}

fn observe_restart(
  out: &mut dyn Write,
  kit: &ActorTestKit,
  events: &TestProbe<ParentEvent>,
  behavior: Behavior<Fail>,
  name: &str,
) -> io::Result<()> {
  let parent = kit.spawn_named(behavior, name);
  let replies = kit.create_test_probe::<u64>();
  let first_child = started_child(events);
  first_child.tell(ChildCommand::Increment);
  let before = read_count(&first_child, &replies);

  parent.tell(Fail);
  events.expect_message(ParentEvent::PreRestart);
  let child = started_child(events);
  let after = read_count(&child, &replies);
  let child_lifetime = if first_child == child {
    "same child"
  } else {
    replies.expect_terminated(&first_child);
    "new child"
  };
  writeln!(out, "{name}: PreRestart, {child_lifetime}, count {before} -> {after}")?;

  kit.stop(&parent);
  events.expect_message(ParentEvent::PostStop);
  writeln!(out, "{name}: PostStop")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-supervision-lifecycle", setup);
  let events = kit.create_test_probe::<ParentEvent>();

  let recreates = parent_that_recreates_children(events.actor_ref().clone());
  observe_restart(out, &kit, &events, recreates, "restart-stop-children")?;
  let keeps = parent_that_keeps_children(events.actor_ref().clone());
  observe_restart(out, &kit, &events, keeps, "restart-keep-children")?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
