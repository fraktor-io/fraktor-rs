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

//! Use `ActorContext::ask_with_status` to unwrap a successful `StatusReply` into `Ok`.
//! Handle a text rejection as an `ErrorMessage` and other ask failures separately.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#actor-ask-with-status`).
//!
//! The actors and protocol live in `fraktor_examples::typed_actor_ask_with_status`, so this example
//! and its tests run the same code.
//!
//! Run with `cargo run -p fraktor-examples --example typed_actor_ask_with_status`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_actor_ask_with_status::{dave, hal, DaveCommand, DoorRequest},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-actor-ask-with-status", setup);
  let hal = kit.spawn_named(hal(), "hal");
  let responses = kit.create_test_probe::<String>();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let dave = kit.spawn_named(dave(hal, timeout, responses.actor_ref().clone()), "dave");

  dave.tell(DaveCommand::Request(DoorRequest::CheckStatus));
  writeln!(out, "{}", responses.receive_message())?;
  dave.tell(DaveCommand::Request(DoorRequest::Open));
  writeln!(out, "{}", responses.receive_message())?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
