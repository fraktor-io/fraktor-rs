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

//! Spawn an anonymous per-session child actor per request using `ActorContext::spawn_anonymous`.
//! Each child collects replies from `key-cabinet` and `drawer`, sends `ReadyToLeaveHome`,
//! and stops itself once both items arrive.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#per-session-child`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_per_session_child`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_per_session_child::{home, HomeCommand, ReadyToLeaveHome},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-per-session-child", setup);
  let home_actor = kit.spawn_named(home(), "home");
  let requester = kit.create_test_probe::<ReadyToLeaveHome>();
  let timeout = Duration::from_secs(3);

  for who in ["Bobby", "Alice"] {
    home_actor.tell(HomeCommand::LeaveHome { who: who.to_owned(), reply_to: requester.actor_ref().clone() });
    let ready = requester.receive_message_within(timeout);
    writeln!(out, "{} is ready to leave home with {:?} and {:?}", ready.who, ready.keys, ready.wallet)?;
  }

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
