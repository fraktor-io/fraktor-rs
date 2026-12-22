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
//! Graceful stop: a coordinator stops its worker first and itself after the worker has terminated.
//!
//! Teaches:
//! - Stopping an actor with `graceful_stop_with` and a custom stop message (`Shutdown`)
//! - A coordinator that watches its worker, stops it with `PoisonPill`, and switches to a shutting-down
//!   behavior with `change_behavior` until the worker's `Terminated` arrives
//! - The future completes with `true` once the coordinator has terminated, and with
//!   `AskError::AskTimedOut` when it does not stop within the timeout
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#gracefulStop-actor`, `#gracefulStop`); Pekko's
//!   `Manager` is `Coordinator` here
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_graceful_stop`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::graceful_stop_with;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_examples::{
  classic_graceful_stop::{Coordinator, Shutdown},
  run_example,
};

const TIMEOUT: Duration = Duration::from_secs(5);

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-graceful-stop", Arc::new(ChannelBoundary::new()), setup);
  let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
  let reply_to = system.function_ref("reply-to", {
    let replies = Arc::clone(&replies);
    move |_, message| {
      if let Ok(mut replies) = replies.lock() {
        replies.push(message);
      }
    }
  });
  let coordinator = system
    .actor_of_named(Props::new(Coordinator::default), "coordinator")
    .map_err(|err| io::Error::other(format!("coordinator creation failed: {err:?}")))?;

  coordinator.tell("job", reply_to.clone());
  system.run_until_idle();

  let stopped = graceful_stop_with(&coordinator, TIMEOUT, Message::new(Shutdown));
  coordinator.tell("job", reply_to);
  system.run_until_idle();

  match stopped.try_await_result(Duration::from_secs(6)) {
    | Ok(stopped) => writeln!(out, "stopped: {stopped}")?,
    | Err(AskError::AskTimedOut(_)) => writeln!(out, "the coordinator was not stopped within 5 seconds")?,
    | Err(err) => return Err(io::Error::other(format!("graceful stop failed: {err:?}"))),
  }
  let reply = replies.lock().map_err(|_| io::Error::other("reply lock poisoned"))?.pop();
  let reply = reply.ok_or_else(|| io::Error::other("the coordinator did not reply to the late job"))?;
  let text = reply.downcast_ref::<&'static str>().ok_or_else(|| io::Error::other("reply was not text"))?;
  writeln!(out, "reply to a job while shutting down: {text}")?;
  writeln!(out, "coordinator terminated: {}", system.is_actor_terminated(&coordinator))?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(TIMEOUT)
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
