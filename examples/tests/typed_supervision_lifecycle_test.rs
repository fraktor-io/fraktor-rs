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

//! Checks the parent and child actors of the typed supervision lifecycle example.

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::typed_supervision_lifecycle::{
  parent_that_keeps_children, parent_that_recreates_children, ChildCommand, Fail, ParentEvent,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

fn started_child(events: &TestProbe<ParentEvent>) -> ActorRef<ChildCommand> {
  match events.receive_message() {
    | ParentEvent::Started(child) => child,
    | other => panic!("expected the parent to start, got {other:?}"),
  }
}

fn read_count(child: &ActorRef<ChildCommand>, replies: &TestProbe<u64>) -> u64 {
  child.tell(ChildCommand::Read(replies.actor_ref().clone()));
  replies.receive_message()
}

#[test]
fn restart_inside_the_supervisor_replaces_the_child() {
  let mut kit = quiet_kit("typed-supervision-restart-stop-children");
  let events = kit.create_test_probe::<ParentEvent>();
  let replies = kit.create_test_probe::<u64>();
  let parent = kit.spawn_named(parent_that_recreates_children(events.actor_ref().clone()), "parent");
  let first_child = started_child(&events);
  first_child.tell(ChildCommand::Increment);
  assert_eq!(read_count(&first_child, &replies), 1);

  parent.tell(Fail);
  events.expect_message(ParentEvent::PreRestart);
  let second_child = started_child(&events);
  assert_ne!(second_child, first_child);
  replies.expect_terminated(&first_child);
  assert_eq!(read_count(&second_child, &replies), 0);

  kit.stop(&parent);
  events.expect_message(ParentEvent::PostStop);
  kit.shutdown_test_kit();
}

#[test]
fn restart_without_stopping_children_keeps_the_child_and_its_count() {
  let mut kit = quiet_kit("typed-supervision-restart-keep-children");
  let events = kit.create_test_probe::<ParentEvent>();
  let replies = kit.create_test_probe::<u64>();
  let parent = kit.spawn_named(parent_that_keeps_children(events.actor_ref().clone()), "parent");
  let first_child = started_child(&events);
  first_child.tell(ChildCommand::Increment);
  assert_eq!(read_count(&first_child, &replies), 1);

  parent.tell(Fail);
  events.expect_message(ParentEvent::PreRestart);
  assert_eq!(started_child(&events), first_child);
  assert_eq!(read_count(&first_child, &replies), 1);

  kit.stop(&parent);
  events.expect_message(ParentEvent::PostStop);
  kit.shutdown_test_kit();
}
