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

//! One active timer of a typed actor.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::{actor::scheduler::Cancellable, drop_one_by_one::DropOneByOne};

use crate::timer::TimerKey;

/// A timer: its key, message, whether it repeats, its generation and the
/// reservation that sends it.
///
/// The key, the message and the reservation are values of the user. Each keeps
/// the panic of its own drop inside ([`DropOneByOne`]).
///
/// Mirrors `TimerSchedulerImpl.Timer`.
pub(crate) struct ActorTimer<T> {
  key: DropOneByOne<Option<TimerKey>>,
  msg: DropOneByOne<Option<T>>,
  task: DropOneByOne<Option<Arc<dyn Cancellable>>>,
  pub(crate) repeat: bool,
  pub(crate) generation: u64,
}

impl<T> ActorTimer<T> {
  /// Returns a timer that has not started.
  pub(crate) fn new(key: TimerKey, msg: T, repeat: bool) -> Self {
    Self { key: DropOneByOne(Some(key)), msg: DropOneByOne(Some(msg)), task: DropOneByOne(None), repeat, generation: 0 }
  }

  pub(crate) fn key(&self) -> &TimerKey {
    self.key.as_ref().expect("a timer keeps its key")
  }

  pub(crate) fn msg(&self) -> &T {
    self.msg.as_ref().expect("a timer keeps its message")
  }

  /// Ends the timer, and returns its message.
  pub(crate) fn into_msg(mut self) -> T {
    self.msg.take().expect("a timer keeps its message")
  }

  /// Gives the timer the reservation that sends it.
  pub(crate) fn started(mut self, task: Arc<dyn Cancellable>) -> Self {
    self.task.0 = Some(task);
    self
  }

  /// Cancels the reservation.
  pub(crate) fn cancel(&self) {
    if let Some(task) = self.task.as_ref() {
      task.cancel();
    }
  }
}
