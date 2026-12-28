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

//! Parent and child actors of the typed supervision lifecycle example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala`
//! (`#restart-stop-children`, `#restart-keep-children`, `#restart-PreRestart-signal`).

mod child_command;
mod fail;
mod parent_event;

use std::io;

pub use child_command::ChildCommand;
pub use fail::Fail;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
};
pub use parent_event::ParentEvent;

/// Counts [`ChildCommand::Increment`] commands from `count`.
#[must_use]
pub fn child_counter(count: u64) -> Behavior<ChildCommand> {
  Behaviors::receive_message(move |command| match command {
    | ChildCommand::Increment => child_counter(count + 1),
    | ChildCommand::Read(reply_to) => {
      reply_to.tell(count);
      Behaviors::same()
    },
  })
}

/// Reports `child` as [`ParentEvent::Started`], fails on [`Fail`], and reports `PreRestart` and
/// `PostStop` (`#restart-PreRestart-signal`).
fn parent(child: ActorRef<ChildCommand>, events: ActorRef<ParentEvent>) -> Behavior<Fail> {
  Behaviors::setup(move |_| {
    events.tell(ParentEvent::Started(child.clone()));
    let events = events.clone();
    Behaviors::try_receive_with_signal(
      |_, Fail| Err(io::Error::other("parent interrupted").into()),
      move |_, signal| {
        match signal {
          | Signal::PreRestart => events.tell(ParentEvent::PreRestart),
          | Signal::PostStop => events.tell(ParentEvent::PostStop),
          | _ => return Ok(Behaviors::unhandled()),
        }
        Ok(Behaviors::same())
      },
    )
  })
}

/// Spawns the child inside the restart supervisor, so each restart stops the old child and
/// creates a new one (`#restart-stop-children`).
#[must_use]
pub fn parent_that_recreates_children(events: ActorRef<ParentEvent>) -> Behavior<Fail> {
  Behaviors::supervise(Behaviors::setup(move |ctx| {
    let child = ctx.spawn(child_counter(0), "counter");
    parent(child, events.clone())
  }))
  .on_failure::<io::Error>(SupervisorStrategy::restart())
}

/// Spawns the child outside the supervisor and restarts without stopping children, so the child
/// and its count survive a restart (`#restart-keep-children`).
#[must_use]
pub fn parent_that_keeps_children(events: ActorRef<ParentEvent>) -> Behavior<Fail> {
  Behaviors::setup(move |ctx| {
    let child = ctx.spawn(child_counter(0), "counter");
    Behaviors::supervise(parent(child, events.clone()))
      .on_failure::<io::Error>(SupervisorStrategy::restart().with_stop_children(false))
  })
}
