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

//! The right to start one outbound stream (`LazyQueueWrapper.runMaterialize`, `Association.scala:107-112`).

use core::mem::replace;

use super::{LaneQueue, OutboundLane};
use crate::kernel::artery::{
  outbound::{TransportKillSwitch, TransportShutdownError},
  send_queue::{SendQueueBuffer, SendQueueHandle},
};

/// The right to start the stream of a lane that is [`LaneQueue::Starting`]. One caller at a time has it.
///
/// When it drops before the stream runs, a panic included, the lane goes back to where it was and keeps its
/// messages. The start has settled then, however it went (see [`OutboundLane::poll_settled`]).
pub(crate) struct LaneClaim<'a, T> {
  pub(crate) lane: &'a OutboundLane<T>,
  /// Makes the queue to go back to. `None` once the lane has left [`LaneQueue::Starting`].
  release: Option<fn(SendQueueBuffer<T>) -> LaneQueue<T>>,
}

impl<'a, T> LaneClaim<'a, T> {
  /// Claims a lane that has never run. `None` when it has, or when another caller starts it.
  ///
  /// # Errors
  ///
  /// Returns [`TransportShutdownError`] for a lane that waits after the shutdown has begun.
  pub(crate) fn waiting(
    lane: &'a OutboundLane<T>,
    transport: &TransportKillSwitch,
  ) -> Result<Option<Self>, TransportShutdownError> {
    let is_claimed = lane.queue.with(|queue| {
      let LaneQueue::Waiting(buffer) = queue else { return Ok(false) };
      if transport.is_shutdown() {
        return Err(TransportShutdownError);
      }
      *queue = LaneQueue::Starting(replace(buffer, SendQueueBuffer::new(0)));
      lane.begin_start();
      Ok(true)
    })?;
    // A claim that is made and dropped here would release the one of the other caller.
    Ok(is_claimed.then(|| Self { lane, release: Some(LaneQueue::Waiting) }))
  }

  /// The claim of the caller whose message has just made a lazy lane [`LaneQueue::Starting`] and has counted the
  /// start.
  pub(crate) const fn restarted(lane: &'a OutboundLane<T>) -> Self {
    Self { lane, release: Some(LaneQueue::Lazy) }
  }

  /// Gives the claim up. The caller has to take the lane out of [`LaneQueue::Starting`].
  pub(crate) const fn forgo(&mut self) {
    self.release = None;
  }
}

impl<T: Send + 'static> LaneClaim<'_, T> {
  /// Sends the messages of the lane to the stream that runs now. A removed lane stays removed.
  ///
  /// # Errors
  ///
  /// Returns the messages when the stream has stopped already.
  pub(crate) fn run(&mut self, running: &SendQueueHandle<T>) -> Result<(), SendQueueBuffer<T>> {
    self.forgo();
    self.lane.queue.with(|queue| match replace(queue, LaneQueue::Running(running.clone())) {
      | LaneQueue::Starting(buffer) => running.inject(buffer),
      | other => {
        *queue = other;
        Ok(())
      },
    })
  }
}

impl<T> Drop for LaneClaim<'_, T> {
  fn drop(&mut self) {
    if let Some(release) = self.release {
      self.lane.queue.with(|queue| {
        if let LaneQueue::Starting(buffer) = queue {
          *queue = release(replace(buffer, SendQueueBuffer::new(0)));
        }
      });
    }
    self.lane.settle_start();
  }
}
