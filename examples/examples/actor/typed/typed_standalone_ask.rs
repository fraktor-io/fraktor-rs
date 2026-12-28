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

//! Use standalone `AskPattern::ask` to request a typed reply from an actor from outside
//! the actor system and handle both granted and rejected responses deterministically.
//! Then send a request whose reply goes to `ActorSystem::ignore_ref` when the reply is not needed.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#standalone-ask`, `#standalone-ask-fail-future`, and `#ignore-reply`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_standalone_ask`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::pattern::AskPattern;
use fraktor_examples::{
  run_example,
  typed_standalone_ask::{cookie_fabric, request_cookies_ignoring_reply, CookieJarReply, GiveMeCookies},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-standalone-ask", setup);
  let cookie_fabric = kit.spawn_named(cookie_fabric(), "cookie-fabric");
  let scheduler = kit.system().scheduler();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for count in [3, 6] {
    let future =
      AskPattern::ask(&cookie_fabric, timeout, scheduler.as_ref(), |reply_to| GiveMeCookies { count, reply_to });
    match future.try_await_result(timeout) {
      | Ok(CookieJarReply::Cookies(granted)) => writeln!(out, "Yay, {granted} cookies!")?,
      | Ok(CookieJarReply::InvalidRequest(reason)) => writeln!(out, "No cookies for me: {reason}")?,
      | Err(error) => writeln!(out, "Boo! didn't get cookies: {error}")?,
    }
  }

  request_cookies_ignoring_reply(&cookie_fabric, kit.system(), 3);
  writeln!(out, "Asked for 3 cookies and ignored the reply")?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
