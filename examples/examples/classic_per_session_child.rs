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

//! Run with `cargo run -p fraktor-examples --example classic_per_session_child`.
//!
//! The drawer has no wallet for Alice. Her caller limits its wait while Bobby's
//! child completes independently. A wait timeout leaves the child waiting for
//! the missing item until a reply arrives or the system shuts down.
//!
//! Pekko v2.0.0 InteractionPatternsSpec.scala:366-459.

use std::{
  io::{self, Write},
  sync::Arc,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_examples::{
  classic_per_session_child::{Fetch, Home, Keys, LeaveHome, ReadyToLeaveHome, Wallet},
  run_example,
};

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-per-session-child", Arc::new(ChannelBoundary::new()), setup);
  let cabinet = system.function_ref("key-cabinet", |sender, message| {
    if let (Some(child), Some(Fetch::Keys(who))) = (sender, message.downcast_ref::<Fetch>()) {
      child.tell(Keys(who.clone()), child.no_sender());
    }
  });
  let drawer = system.function_ref("drawer", |sender, message| {
    if let (Some(child), Some(Fetch::Wallet(who))) = (sender, message.downcast_ref::<Fetch>()) {
      if who == "Bobby" {
        child.tell(Wallet(who.clone()), child.no_sender());
      }
    }
  });
  let props = Props::new(move || Home::new(cabinet.clone(), drawer.clone()));
  let home =
    system.actor_of_named(props, "home").map_err(|err| io::Error::other(format!("cannot start home: {err:?}")))?;

  let alice = home.ask(LeaveHome("Alice".into()));
  let bobby = home.ask(LeaveHome("Bobby".into()));
  system.run_until_idle();
  let timeout = Duration::from_secs(5);
  let reply = bobby.try_await_result(timeout).map_err(io::Error::other)?;
  let ready = reply.downcast_ref::<ReadyToLeaveHome>().ok_or_else(|| io::Error::other("unexpected reply"))?;
  writeln!(out, "{} is ready to leave with keys and a wallet", ready.who)?;
  match alice.try_await_result(Duration::from_millis(50)) {
    | Err(AskError::WaitTimedOut) => writeln!(out, "Alice is still waiting for a wallet")?,
    | Err(err) => return Err(io::Error::other(err)),
    | Ok(_) => return Err(io::Error::other("Alice left without a wallet")),
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(timeout).map_err(|err| io::Error::other(format!("termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
