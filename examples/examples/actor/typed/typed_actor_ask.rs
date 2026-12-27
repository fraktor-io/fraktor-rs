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

//! Use `ActorContext::ask` to turn a reply or a timeout into an actor's own message.
//! Capture an immutable request ID in the reply mapper to correlate the result.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#actor-ask`).
//!
//! The actors and protocol live in `fraktor_examples::typed_actor_ask`, so this example and its
//! tests run the same code.
//!
//! Run with `cargo run -p fraktor-examples --example typed_actor_ask`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_actor_ask::{dave, hal, AdaptedResponse},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-actor-ask", setup);
  let hal = kit.spawn_named(hal(), "hal");
  let responses = kit.create_test_probe::<AdaptedResponse>();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  kit.spawn_named(dave(hal, timeout, responses.actor_ref().clone()), "dave");

  let mut replies = responses.receive_messages(2);
  replies.sort_by_key(|reply| reply.request_id);
  for AdaptedResponse { request_id, message } in replies {
    match request_id {
      | Some(id) => writeln!(out, "HAL (request {id}): {message}")?,
      | None => writeln!(out, "HAL: {message}")?,
    }
  }

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
