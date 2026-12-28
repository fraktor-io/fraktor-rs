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

//! Checks the counter and supervision strategies of the typed supervision strategies example.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::typed_supervision_strategies::{limited_counter, restarting_counter, resuming_counter, Command};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

fn read_count(actor: &ActorRef<Command>, replies: &TestProbe<u64>) -> u64 {
  actor.tell(Command::Read(replies.actor_ref().clone()));
  replies.receive_message()
}

#[test]
fn restart_resets_the_count_after_an_io_failure() {
  let mut kit = quiet_kit("typed-supervision-restart");
  let replies = kit.create_test_probe::<u64>();
  let counter = kit.spawn_named(restarting_counter(), "restarting");

  counter.tell(Command::Increment(3));
  assert_eq!(read_count(&counter, &replies), 4);
  counter.tell(Command::Fail);
  assert_eq!(read_count(&counter, &replies), 1);

  kit.shutdown_test_kit();
}

#[test]
fn resume_keeps_the_count_after_an_io_failure() {
  let mut kit = quiet_kit("typed-supervision-resume");
  let replies = kit.create_test_probe::<u64>();
  let counter = kit.spawn_named(resuming_counter(), "resuming");

  counter.tell(Command::Increment(3));
  counter.tell(Command::Fail);
  assert_eq!(read_count(&counter, &replies), 4);

  kit.shutdown_test_kit();
}

#[test]
fn a_negative_increment_stops_the_restarting_counter() {
  let mut kit = quiet_kit("typed-supervision-multiple");
  let replies = kit.create_test_probe::<u64>();
  let counter = kit.spawn_named(restarting_counter(), "restarting");

  counter.tell(Command::Increment(-1));
  replies.expect_terminated(&counter);

  kit.shutdown_test_kit();
}

#[test]
fn the_restart_limit_stops_the_counter_on_the_third_failure() {
  let mut kit = quiet_kit("typed-supervision-restart-limit");
  let replies = kit.create_test_probe::<u64>();
  let window = kit.test_kit_settings().dilated(Duration::from_secs(10));
  let counter = kit.spawn_named(limited_counter(window), "limited");

  for _ in 0..2 {
    counter.tell(Command::Increment(3));
    counter.tell(Command::Fail);
    assert_eq!(read_count(&counter, &replies), 1);
  }
  counter.tell(Command::Fail);
  replies.expect_terminated(&counter);

  kit.shutdown_test_kit();
}
