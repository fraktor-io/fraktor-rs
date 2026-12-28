// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Health responder and backoff supervision of the typed supervision backoff example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/SingletonCompileOnlySpec.scala`
//! (`#backoff`).

mod command;
mod restart_event;

use std::{
  io,
  time::{Duration, Instant},
};

pub use command::Command;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
};
pub use restart_event::RestartEvent;

/// Answers [`Command::CheckHealth`] with `ready`, fails on [`Command::Fail`], and reports when it
/// starts and when it receives `PreRestart`.
#[must_use]
pub fn health_responder(events: ActorRef<RestartEvent>) -> Behavior<Command> {
  Behaviors::setup(move |_| {
    events.tell(RestartEvent::Started(Instant::now()));
    let events = events.clone();
    Behaviors::try_receive_with_signal(
      |_, command| match command {
        | Command::CheckHealth(reply_to) => {
          reply_to.tell("ready");
          Ok(Behaviors::same())
        },
        | Command::Fail => Err(io::Error::other("service unavailable").into()),
      },
      move |_, signal| match signal {
        | Signal::PreRestart => {
          events.tell(RestartEvent::PreRestart(Instant::now()));
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::unhandled()),
      },
    )
  })
}

/// Restarts [`health_responder`] on [`io::Error`] after a backoff that starts at `min_backoff`,
/// doubles on each consecutive failure up to `max_backoff`, has no random jitter, and resets after
/// `reset_after` without failures (`#backoff`).
#[must_use]
pub fn backoff_health_responder(
  events: ActorRef<RestartEvent>,
  min_backoff: Duration,
  max_backoff: Duration,
  reset_after: Duration,
) -> Behavior<Command> {
  let strategy =
    SupervisorStrategy::restart_with_backoff(min_backoff, max_backoff, 0.0).with_reset_backoff_after(reset_after);
  Behaviors::supervise(health_responder(events)).on_failure::<io::Error>(strategy)
}
