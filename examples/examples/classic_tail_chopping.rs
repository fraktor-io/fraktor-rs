// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Give a backup replica a chance to answer when the primary is slow.
//! The virtual clock drives two single-shot Classic timers without sleeping.
//!
//! Pekko v2.0.0 TailChopping.scala:28-66.
//! Run with `cargo run -p fraktor-examples --example classic_tail_chopping`.

use std::{
  io::{self, Write},
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_examples::{
  classic_tail_chopping::{Lookup, Outcome, Reply, TailChopping},
  no_std_minimal::NoStdClock,
  run_example,
};

const TICK: Duration = Duration::from_millis(10);

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-tail-chopping", Arc::new(ChannelBoundary::new()), setup);
  let clock = NoStdClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let silent = system.function_ref("silent", |_, _| {});
  let replica = system.function_ref("replica", |sender, message| {
    if let (Some(lookup), Some(Lookup)) = (sender, message.downcast_ref::<Lookup>()) {
      lookup.tell(Reply("replica result"), lookup.no_sender());
    }
  });
  let (tx, results) = mpsc::channel();
  let requester = system.function_ref("requester", move |_, message| {
    if let Some(result) = message.downcast_ref::<Outcome>() {
      tx.send(*result).expect("the caller keeps the receiver until shutdown");
    }
  });

  for (label, backup) in [("backup", replica), ("both silent", silent.clone())] {
    let primary = silent.clone();
    let reply_to = requester.clone();
    let lookup = system.actor_of(Props::new(move || {
      TailChopping::new(
        primary.clone(),
        backup.clone(),
        Duration::from_millis(180),
        Duration::from_millis(280),
        reply_to.clone(),
      )
    }));
    system.run_until_idle();
    for _ in 0..50 {
      if system.is_actor_terminated(&lookup) {
        break;
      }
      clock.advance(TICK);
      system.run_until_idle();
    }
    match results.try_recv().map_err(io::Error::other)? {
      | Outcome::Found(value) => writeln!(out, "{label}: {value}")?,
      | Outcome::TimedOut => writeln!(out, "{label}: timed out")?,
    }
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
