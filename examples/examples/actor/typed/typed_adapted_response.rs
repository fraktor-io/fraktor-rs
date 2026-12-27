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

//! Adapt a backend's start, progress, and completion messages with one `message_adapter`.
//! Track each translation by job ID so its result reaches the original requester.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#adapted-response`).
//!
//! The actors and protocol live in `fraktor_examples::typed_adapted_response`, so this example and
//! its tests run the same code.
//!
//! Run with `cargo run -p fraktor-examples --example typed_adapted_response`.

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_adapted_response::{backend, frontend, FrontendCommand},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-adapted-response", setup);
  let backend = kit.spawn_named(backend(), "backend");
  let frontend = kit.spawn_named(frontend(backend), "frontend");
  let guide = kit.create_test_probe::<String>();
  let reference = kit.create_test_probe::<String>();

  frontend.tell(FrontendCommand::Translate {
    site: "https://example.org/guide/".to_owned(),
    reply_to: guide.actor_ref().clone(),
  });
  frontend.tell(FrontendCommand::Translate {
    site: "https://example.org/reference/".to_owned(),
    reply_to: reference.actor_ref().clone(),
  });
  writeln!(out, "Translated: {}", guide.receive_message())?;
  writeln!(out, "Translated: {}", reference.receive_message())?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
