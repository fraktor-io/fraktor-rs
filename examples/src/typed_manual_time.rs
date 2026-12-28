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

//! Shared actors and protocols for the deterministic `ManualTime` test example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/ManualTimerExampleSpec.scala`.

mod tick;
mod timer_command;
mod timer_event;
mod tock;

use std::{sync::Arc, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

pub use tick::Tick;
pub use timer_command::TimerCommand;
pub use timer_event::TimerEvent;
pub use tock::Tock;

/// Schedules a single [`Tick`] after `delay` and notifies `reply_to` with [`Tock`] when it fires.
#[must_use]
pub fn single_tick_actor(delay: Duration, reply_to: ActorRef<Tock>) -> Behavior<Tick> {
  Behaviors::try_with_timers(move |timer| {
    timer.start_single_timer("tick", Tick, delay)?;
    let reply_to = reply_to.clone();
    Ok(Behaviors::receive_message(move |_: Tick| {
      reply_to.tell(Tock);
      Behaviors::same()
    }))
  })
}

/// Schedules a fixed-delay [`Tick`] every `interval` and notifies `reply_to` with [`Tock`] on each tick.
#[must_use]
pub fn repeated_tick_actor(interval: Duration, reply_to: ActorRef<Tock>) -> Behavior<Tick> {
  Behaviors::try_with_timers(move |timer| {
    timer.start_timer_with_fixed_delay("tick", Tick, interval)?;
    let reply_to = reply_to.clone();
    Ok(Behaviors::receive_message(move |_: Tick| {
      reply_to.tell(Tock);
      Behaviors::same()
    }))
  })
}

/// Schedules a fixed-delay timer under key `"T"` starting at generation `1`.
///
/// When [`TimerCommand::SlowThenBump`] arrives, this actor invokes `on_slow_bump`, replaces key `"T"`
/// with the new generation so any stale enqueued tick is discarded, and emits
/// [`TimerEvent::SlowThenBumpAck`].
#[must_use]
pub fn replaceable_timer_actor<F>(
  interval: Duration,
  reply_to: ActorRef<TimerEvent>,
  on_slow_bump: F,
) -> Behavior<TimerCommand>
where
  F: Fn() + Send + Sync + 'static,
{
  let on_slow_bump = Arc::new(on_slow_bump);
  Behaviors::try_with_timers(move |timer| {
    timer.start_timer_with_fixed_delay("T", TimerCommand::Tick(1), interval)?;
    reply_to.tell(TimerEvent::Started);

    let reply_to = reply_to.clone();
    let on_slow_bump = Arc::clone(&on_slow_bump);
    Ok(Behaviors::try_receive_message(move |command| match command {
      | TimerCommand::Tick(generation) => {
        reply_to.tell(TimerEvent::Tock(generation));
        Ok(Behaviors::same())
      },
      | TimerCommand::SlowThenBump(next_generation) => {
        on_slow_bump();
        timer.start_timer_with_fixed_delay("T", TimerCommand::Tick(next_generation), interval)?;
        reply_to.tell(TimerEvent::SlowThenBumpAck);
        Ok(Behaviors::same())
      },
    }))
  })
}
