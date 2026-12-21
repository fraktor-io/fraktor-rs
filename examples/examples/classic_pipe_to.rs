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

//! Pipe storage replies back to a Classic customer repository with `AskFuture::pipe_to`.
//! Pekko v2.0.0 InteractionPatternsSpec.scala:594-646 and PipeToSupport.scala:31-35.
//!
//! Run with `cargo run -p fraktor-examples --example classic_pipe_to`.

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
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_examples::{
  classic_pipe_to::{CustomerRepository, Update, UpdateResult},
  run_example,
};

fn run(out: &mut dyn Write) -> io::Result<()> {
  let timeout = Duration::from_secs(5);
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-pipe-to", Arc::new(ChannelBoundary::new()), setup);
  let store = system.function_ref("store", |sender, message| {
    if let (Some(reply_to), Some(update)) = (sender, message.downcast_ref::<Update>()) {
      let result = match update.0 {
        | 1 => Status::success(()),
        | _ => Status::failure(io::Error::other("customer not found")),
      };
      reply_to.tell(result, reply_to.no_sender());
    }
  });
  let props = Props::new(move || CustomerRepository::new(store.clone(), Timeout::new(timeout)));
  let repository = system
    .actor_of_named(props, "repository")
    .map_err(|err| io::Error::other(format!("cannot start repository: {err:?}")))?;
  let results = [1, 2].map(|id| repository.ask_with_timeout(Update(id), Timeout::new(timeout)));
  system.run_until_idle();
  for result in results {
    let message =
      result.try_await_result(timeout).map_err(|err| io::Error::other(format!("update failed: {err:?}")))?;
    match message.downcast_ref::<UpdateResult>() {
      | Some(UpdateResult::Saved(id)) => writeln!(out, "Saved customer {id}")?,
      | Some(UpdateResult::Failed(id, reason)) => writeln!(out, "Cannot save customer {id}: {reason}")?,
      | None => return Err(io::Error::other("unexpected repository reply")),
    }
  }
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(timeout).map_err(|err| io::Error::other(format!("termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
