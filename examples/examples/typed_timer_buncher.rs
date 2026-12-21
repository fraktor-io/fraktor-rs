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

//! Flush a batch at its maximum size or when the first item's one-shot timer fires.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#timer`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_timer_buncher`.

use std::{
  io::{self, Write},
  num::NonZeroUsize,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_timer_buncher::{buncher, Command},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-timer-buncher", setup);
  let batches = kit.create_test_probe::<Vec<String>>();
  let after = kit.test_kit_settings().dilated(Duration::from_millis(120));
  let max_size = NonZeroUsize::new(3).expect("nonzero batch size");
  let buncher = kit.spawn_named(buncher(batches.actor_ref().clone(), max_size, after), "buncher");

  for item in ["one", "two"] {
    buncher.tell(Command::Add(item.to_owned()));
  }
  writeln!(out, "timeout: {:?}", batches.receive_message())?;

  for item in ["three", "four", "five"] {
    buncher.tell(Command::Add(item.to_owned()));
  }
  writeln!(out, "max size: {:?}", batches.receive_message())?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
