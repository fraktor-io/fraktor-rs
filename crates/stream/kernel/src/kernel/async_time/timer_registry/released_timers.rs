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

//! What a stage or a whole registry lets go of when its timers end.

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};

use fraktor_actor_port::{execution_host, PanicPayload};

use crate::kernel::{
  async_time::{TimerHandler, TimerKey},
  error::StreamError,
  fusing::{TimerTask, TimerTasks},
};

/// Tasks, handlers and the host that left a [`TimerRegistryState`](super::TimerRegistryState), to release outside
/// its lock.
///
/// The JVM only clears references here (`GraphStage.scala:1986-1992`). In Rust the destructor of a handler and the
/// cancellation of a task run code of the user, which may panic. Each value is dropped in a catch of its own, so
/// such a panic keeps no other value, and no second one aborts the process while the first unwinds.
#[must_use]
pub(crate) struct ReleasedTimers {
  tasks: BTreeMap<(usize, TimerKey), TimerTask>,
  handlers: Vec<Box<dyn TimerHandler>>,
  host: Option<TimerTasks>,
}

impl ReleasedTimers {
  pub(crate) const fn new(
    tasks: BTreeMap<(usize, TimerKey), TimerTask>,
    handlers: Vec<Box<dyn TimerHandler>>,
    host: Option<TimerTasks>,
  ) -> Self {
    Self { tasks, handlers, host }
  }

  /// Releases everything and discards every panic, for an owner that has nobody left to tell.
  pub(crate) fn discard(self) {
    if let Some(payload) = self.drop_each() {
      StreamError::run_cleanup(move || payload);
    }
  }

  /// Releases everything and then goes on with the first panic, which is a failure of the `postStop` of the stage.
  pub(crate) fn release(self) {
    if let Some(payload) = self.drop_each() {
      execution_host().resume(payload);
    }
  }

  /// Drops each value and returns the first panic.
  fn drop_each(self) -> Option<PanicPayload> {
    let mut first = None;
    self.tasks.into_values().for_each(|task| Self::drop_one(&mut first, task));
    self.handlers.into_iter().for_each(|handler| Self::drop_one(&mut first, handler));
    Self::drop_one(&mut first, self.host);
    first
  }

  fn drop_one<T>(first: &mut Option<PanicPayload>, value: T) {
    let mut value = Some(value);
    match execution_host().catch(&mut || drop(value.take())) {
      | Err(later) if first.is_some() => StreamError::run_cleanup(move || later),
      | Err(payload) => *first = Some(payload),
      | Ok(()) => {},
    }
  }
}
