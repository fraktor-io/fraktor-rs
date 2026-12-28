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

//! Typed HotSwap: changing behavior by returning the next `Behavior`.
//!
//! Teaches:
//! - Switching between `angry` and `happy` by returning the next `Behavior`, where the classic actor
//!   calls `ActorContext::change_behavior`
//! - Staying in the current behavior with `Behaviors::same`
//! - Keeping the previous behavior as a value and returning it, because typed actors have no
//!   behavior stack and no counterpart of `push_behavior` and `pop_behavior`
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#hot-swap-actor`, `#swapper`)
//! - `docs/src/main/paradox/typed/from-classic.md` (`become`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_hotswap_become`

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_hotswap_become::{hot_swap, swapper, MoodCommand, Swap},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run_hot_swap(kit: &ActorTestKit, out: &mut dyn Write) -> io::Result<()> {
  let probe = kit.create_test_probe::<&'static str>();
  let hot = kit.spawn_named(hot_swap(), "hot");
  let be_angry = || MoodCommand::Foo { reply_to: probe.actor_ref().clone() };
  let be_happy = || MoodCommand::Bar { reply_to: probe.actor_ref().clone() };

  for command in [be_angry(), be_angry(), be_happy(), be_happy(), be_angry(), be_angry()] {
    hot.tell(command);
  }
  for reply in probe.receive_messages(3) {
    writeln!(out, "hotswap: {reply}")?;
  }
  Ok(())
}

fn run_swapper(kit: &ActorTestKit, out: &mut dyn Write) -> io::Result<()> {
  let probe = kit.create_test_probe::<&'static str>();
  let swap = kit.spawn_named(swapper(probe.actor_ref().clone()), "swapper");
  for _ in 0..6 {
    swap.tell(Swap);
  }
  for word in probe.receive_messages(6) {
    writeln!(out, "swapper: {word}")?;
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-hotswap-become", setup);
  run_hot_swap(&kit, out)?;
  run_swapper(&kit, out)?;
  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
