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

//! Batches messages using a timer that starts with the first item.

mod command;

use std::{num::NonZeroUsize, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::TimerScheduler,
};

pub use command::Command;

const BATCH_TIMER: &str = "flush-batch";

/// Sends each batch to `target` when a later item brings its size to
/// `max_size`, or when `after` elapses from its first item.
pub fn buncher(target: ActorRef<Vec<String>>, max_size: NonZeroUsize, after: Duration) -> Behavior<Command> {
  Behaviors::with_timers(move |timers| Buncher { target: target.clone(), max_size, after, timers }.collect(Vec::new()))
}

#[derive(Clone)]
struct Buncher {
  target: ActorRef<Vec<String>>,
  max_size: NonZeroUsize,
  after: Duration,
  timers: TimerScheduler<Command>,
}

impl Buncher {
  fn collect(self, pending: Vec<String>) -> Behavior<Command> {
    Behaviors::try_receive_message(move |command| match command {
      | Command::Add(item) => {
        let mut next = pending.clone();
        next.push(item);
        if pending.is_empty() {
          self.timers.start_single_timer(BATCH_TIMER, Command::Timeout, self.after)?;
        } else if next.len() == self.max_size.get() {
          self.timers.cancel(BATCH_TIMER);
          return Ok(self.flush(next));
        }
        Ok(self.clone().collect(next))
      },
      | Command::Timeout if !pending.is_empty() => Ok(self.flush(pending.clone())),
      | Command::Timeout => Ok(Behaviors::unhandled()),
    })
  }

  fn flush(&self, batch: Vec<String>) -> Behavior<Command> {
    self.target.tell(batch);
    self.clone().collect(Vec::new())
  }
}
