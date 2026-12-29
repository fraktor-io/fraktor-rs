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

//! A thread that gets the workers of an executor to a thread that is free.

use std::{sync::Arc, thread::Builder, time::Duration};

use fraktor_actor_domain::executor::LookoutRound;
use tokio::runtime::Handle;

use super::run_queue::{RunQueue, Sight};

/// How long a task waits before the lookout wakes the runtime: 10 milliseconds.
const ROUND: LookoutRound = LookoutRound::new(10);

/// Wakes the runtime while a task waits in a [`RunQueue`].
///
/// Tokio counts on tasks that do not block. A thread that takes two workers from
/// the queue of the runtime tells no other thread about the second one, and a
/// thread may fall asleep without another look at the queues, because the first
/// one is awake and comes back to them. When that one blocks in an actor instead,
/// the second worker stays where it is, next to threads that sleep.
///
/// The thread that blocks cannot prevent this: the other one may fall asleep
/// later. So it takes a thread outside the runtime. A task that such a thread
/// spawns wakes one that sleeps, which then takes work from the others.
pub(super) struct Lookout {
  queue: Arc<RunQueue>,
  handle: Handle,
  /// Shared with each empty task that has not run yet.
  pending: Arc<()>,
}

impl Lookout {
  /// Starts the lookout for the workers of `queue`, which are tasks of the runtime
  /// of `handle`. A runtime with one thread has none that could be woken.
  ///
  /// Without a thread for the lookout, the executor goes on with the wake-ups of
  /// Tokio alone.
  pub(super) fn start(queue: &Arc<RunQueue>, handle: &Handle) {
    if handle.metrics().num_workers() < 2 {
      return;
    }
    let lookout = Self { queue: Arc::clone(queue), handle: handle.clone(), pending: Arc::new(()) };
    drop(Builder::new().name("tokio-dispatcher-lookout".to_owned()).spawn(move || lookout.keep()));
  }

  /// Makes rounds until all workers have left the runtime.
  fn keep(self) {
    loop {
      match self.queue.watch(self.round()) {
        | Sight::Waiting => self.nudge(),
        | Sight::Empty => {},
        | Sight::Over => return,
      }
    }
  }

  /// A round takes longer for each empty task that has not run, so that few of them
  /// gather while all threads are busy.
  fn round(&self) -> Duration {
    Duration::from_millis(ROUND.millis(Arc::strong_count(&self.pending)))
  }

  fn nudge(&self) {
    let pending = Arc::clone(&self.pending);
    drop(self.handle.spawn(async move { drop(pending) }));
  }
}
