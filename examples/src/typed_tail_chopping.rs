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

//! Starts a lookup at the primary and gives a backup a chance to answer after a delay.

mod command;
mod lookup;
mod outcome;

use std::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::TimerScheduler,
};

pub use command::Command;
pub use lookup::Lookup;
pub use outcome::Outcome;

/// Returns the first reply or reports a timeout after both lookups have been sent.
pub fn tail_chopping(
  primary: ActorRef<Lookup>,
  backup: ActorRef<Lookup>,
  next_request_after: Duration,
  final_timeout: Duration,
  reply_to: ActorRef<Outcome>,
) -> Behavior<Command> {
  Behaviors::setup(move |ctx| {
    let request = Lookup { reply_to: ctx.message_adapter(Command::Reply) };
    let primary = primary.clone();
    let backup = backup.clone();
    let reply_to = reply_to.clone();
    Behaviors::try_with_timers(move |timers| {
      primary.tell(request.clone());
      timers.start_single_timer("try-backup", Command::TryBackup, next_request_after)?;
      Ok(waiting(timers, backup.clone(), request.clone(), reply_to.clone(), final_timeout))
    })
  })
}

fn waiting(
  timers: TimerScheduler<Command>,
  backup: ActorRef<Lookup>,
  request: Lookup,
  reply_to: ActorRef<Outcome>,
  final_timeout: Duration,
) -> Behavior<Command> {
  Behaviors::try_receive_message(move |command| match command {
    | Command::TryBackup => {
      backup.tell(request.clone());
      timers.start_single_timer("final-timeout", Command::FinalTimeout, final_timeout)?;
      Ok(Behaviors::same())
    },
    | Command::Reply(value) => {
      reply_to.tell(Outcome::Found(value));
      Ok(Behaviors::stopped())
    },
    | Command::FinalTimeout => {
      reply_to.tell(Outcome::TimedOut);
      Ok(Behaviors::stopped())
    },
  })
}
