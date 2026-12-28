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

//! Compare how restart and resume handle the counter state after a failure.
//! Choose a strategy by error type and stop an actor once it exhausts its restart limit.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala`
//! (`#restart`, `#resume`, `#restart-limit`, `#multiple`, `#wrap`, `#top-level`).
//!
//! The counter and its supervision strategies live in `fraktor_examples::typed_supervision_strategies`,
//! so this example and its tests run the same code.
//!
//! Run with `cargo run -p fraktor-examples --example typed_supervision_strategies`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  run_example,
  typed_supervision_strategies::{limited_counter, restarting_counter, resuming_counter, Command},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

fn read_count(actor: &ActorRef<Command>, replies: &TestProbe<u64>) -> u64 {
  actor.tell(Command::Read(replies.actor_ref().clone()));
  replies.receive_message()
}

fn show_failure(
  out: &mut dyn Write,
  actor: &ActorRef<Command>,
  replies: &TestProbe<u64>,
  name: &str,
) -> io::Result<()> {
  actor.tell(Command::Increment(3));
  let before = read_count(actor, replies);
  actor.tell(Command::Fail);
  let after = read_count(actor, replies);
  writeln!(out, "{name}: count {before} -> {after}")
}

fn restart_limit(out: &mut dyn Write, kit: &ActorTestKit, replies: &TestProbe<u64>) -> io::Result<()> {
  let window = kit.test_kit_settings().dilated(Duration::from_secs(10));
  let limited = kit.spawn_named(limited_counter(window), "limited");

  for retry in 1..=2 {
    limited.tell(Command::Increment(3));
    limited.tell(Command::Fail);
    writeln!(out, "restart limit: count after retry {retry} is {}", read_count(&limited, replies))?;
  }
  limited.tell(Command::Fail);
  replies.expect_terminated(&limited);
  writeln!(out, "restart limit: third failure stopped the actor")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-supervision-strategies", setup);
  let replies = kit.create_test_probe::<u64>();
  let restarting = kit.spawn_named(restarting_counter(), "restarting");
  let resuming = kit.spawn_named(resuming_counter(), "resuming");

  show_failure(out, &restarting, &replies, "restart")?;
  show_failure(out, &resuming, &replies, "resume")?;
  restarting.tell(Command::Increment(-1));
  replies.expect_terminated(&restarting);
  writeln!(out, "multiple strategies: invalid increment stopped the actor")?;
  restart_limit(out, &kit, &replies)?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
