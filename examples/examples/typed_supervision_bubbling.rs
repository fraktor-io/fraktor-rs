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

//! Let a worker failure bubble up through two managers using `watch`.
//! Leaving `Terminated` unhandled raises `DeathPactException`, which the boss supervises.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FaultToleranceDocSpec.scala`
//! (`#bubbling-example`).
//!
//! The actors live in `fraktor_examples::typed_supervision_bubbling`, so this example and its tests
//! run the same code.
//!
//! Run with `cargo run -p fraktor-examples --example typed_supervision_bubbling`.

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_supervision_bubbling::{boss, Command},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-supervision-bubbling", setup);
  let started = kit.create_test_probe::<()>();
  let replies = kit.create_test_probe::<&'static str>();
  let boss = kit.spawn_named(boss(started.actor_ref().clone()), "boss");
  started.expect_message(());

  boss.tell(Command::Hello { message: "hello before", reply_to: replies.actor_ref().clone() });
  writeln!(out, "before failure: {}", replies.receive_message())?;
  boss.tell(Command::Fail);
  started.expect_message(());
  writeln!(out, "failure: boss restarted")?;
  boss.tell(Command::Hello { message: "hello after", reply_to: replies.actor_ref().clone() });
  writeln!(out, "after restart: {}", replies.receive_message())?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
