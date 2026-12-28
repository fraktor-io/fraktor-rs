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

//! Use standalone `AskPattern::ask_with_status` from outside the actor system to unwrap
//! successful `StatusReply` payloads and distinguish `ErrorMessage` rejections from ask failures.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#standalone-ask-with-status` and `#standalone-ask-with-status-fail-future`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_standalone_ask_with_status`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::pattern::ErrorMessage;
use fraktor_actor_kernel::kernel::pattern::StatusAskError;
use fraktor_actor_typed_kernel::pattern::AskPattern;
use fraktor_examples::{
  run_example,
  typed_standalone_ask::{cookie_fabric_with_status, Cookies, GiveMeCookiesWithStatus},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-standalone-ask-with-status", setup);
  let cookie_fabric = kit.spawn_named(cookie_fabric_with_status(), "cookie-fabric-with-status");
  let scheduler = kit.system().scheduler();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for count in [3, 6] {
    let future = AskPattern::ask_with_status(&cookie_fabric, timeout, scheduler.as_ref(), |reply_to| {
      GiveMeCookiesWithStatus { count, reply_to }
    });
    match future.try_await_result(timeout) {
      | Ok(Cookies(granted)) => writeln!(out, "Yay, {granted} cookies!")?,
      | Err(StatusAskError::Reply(error)) => match error.downcast_ref::<ErrorMessage>() {
        | Some(reason) => writeln!(out, "No cookies for me: {reason}")?,
        | None => writeln!(out, "Boo! didn't get cookies: {error}")?,
      },
      | Err(error @ (StatusAskError::Ask(_) | StatusAskError::UnexpectedReply)) => {
        writeln!(out, "Boo! didn't get cookies: {error}")?;
      },
    }
  }

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
