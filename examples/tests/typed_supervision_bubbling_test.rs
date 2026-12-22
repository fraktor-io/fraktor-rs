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

//! Checks the boss, middle manager, and worker of the typed supervision bubbling example.

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::typed_supervision_bubbling::{boss, Command};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn a_worker_failure_bubbles_up_and_restarts_the_boss() {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-supervision-bubbling-test", setup);
  let started = kit.create_test_probe::<()>();
  let replies = kit.create_test_probe::<&'static str>();
  let boss = kit.spawn_named(boss(started.actor_ref().clone()), "boss");
  started.expect_message(());

  boss.tell(Command::Hello { message: "hello before", reply_to: replies.actor_ref().clone() });
  replies.expect_message("hello before");
  started.expect_no_message();

  boss.tell(Command::Fail);
  started.expect_message(());
  boss.tell(Command::Hello { message: "hello after", reply_to: replies.actor_ref().clone() });
  replies.expect_message("hello after");

  kit.shutdown_test_kit();
}
