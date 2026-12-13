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

//! In-memory boundary for an actor system driven by the replay.

use std::{
  collections::VecDeque,
  sync::Mutex,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};

pub(crate) struct QueueBoundary {
  queue: Mutex<Option<VecDeque<Envelope>>>,
  epoch: Instant,
}

impl QueueBoundary {
  pub(crate) fn new() -> Self {
    Self { queue: Mutex::new(Some(VecDeque::new())), epoch: Instant::now() }
  }
}

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    if let Some(queue) = &mut *self.queue.lock().expect("boundary queue") {
      queue.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().expect("boundary queue").as_mut()?.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    self.queue.lock().expect("boundary queue").as_ref().is_some_and(|queue| !queue.is_empty())
  }

  fn close(&self) {
    let queue = self.queue.lock().expect("boundary queue").take();
    drop(queue);
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.epoch.elapsed())
  }
}
