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

//! The queue and the run of one outbound stream (`Association.scala:77-120`, `205`).

use alloc::vec::Vec;
use core::{
  mem::take,
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::framing::StreamId;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  flow_control::{KillSwitch, SharedKillSwitch},
};

use super::OutboundRun;
use crate::kernel::{
  artery::{
    outbound::OutboundStopError,
    send_queue::{SendQueueBuffer, SendQueueHandle},
  },
  sync::LockCell,
};

/// Where the messages of a stream go.
pub(crate) enum LaneQueue<T> {
  /// To a queue that the stream gets when it has started (`QueueWrapperImpl`).
  Waiting(SendQueueBuffer<T>),
  /// To the same queue, while the one caller with the [`LaneClaim`](super::LaneClaim) starts the stream
  /// (`onlyOnce`, `Association.scala:107-112`).
  Starting(SendQueueBuffer<T>),
  /// To an empty queue. The first message starts the stream (`LazyQueueWrapper`).
  Lazy(SendQueueBuffer<T>),
  /// To the running stream.
  Running(SendQueueHandle<T>),
  /// Nowhere, because there are no large message destinations (`DisabledQueueWrapper`).
  Disabled,
  /// Nowhere, because the association was removed (`RemovedQueueWrapper`).
  Removed,
}

/// The starts of a lane that have a claim and have not settled, and who waits for them.
///
/// [`LaneQueue::Starting`] does not tell it, because a removal replaces the queue while the stream starts. It is a
/// number, because the next claim may come before the previous one drops.
#[derive(Default)]
struct StartsInFlight {
  count: usize,
  waiting: Vec<Waker>,
}

/// One outbound stream.
pub(crate) struct OutboundLane<T> {
  pub(crate) stream: StreamId,
  pub(crate) capacity: usize,
  pub(crate) queue: LockCell<LaneQueue<T>>,
  pub(crate) run: LockCell<Option<OutboundRun>>,
  /// Taken inside of `queue`, never around it.
  starts: LockCell<StartsInFlight>,
}

impl<T> OutboundLane<T> {
  pub(crate) fn new(stream: StreamId, capacity: usize, is_enabled: bool) -> Self {
    let queue = if is_enabled { LaneQueue::Waiting(SendQueueBuffer::new(capacity)) } else { LaneQueue::Disabled };
    Self {
      stream,
      capacity,
      queue: LockCell::new(SpinLockFactory.new_lock(), queue),
      run: LockCell::new(SpinLockFactory.new_lock(), None),
      starts: LockCell::new(SpinLockFactory.new_lock(), StartsInFlight::default()),
    }
  }

  /// Counts a start. The caller holds the lock of `queue`, in which it has looked at the shutdown and makes the
  /// queue [`LaneQueue::Starting`].
  pub(crate) fn begin_start(&self) {
    self.starts.with(|starts| starts.count += 1);
  }

  /// The run of a start is in `run` now, or there will be none.
  pub(crate) fn settle_start(&self) {
    let waiting = self.starts.with(|starts| {
      starts.count -= 1;
      if starts.count == 0 {
        take(&mut starts.waiting)
      } else {
        Vec::new()
      }
    });
    waiting.into_iter().for_each(Waker::wake);
  }

  /// Ready when nobody starts the stream.
  ///
  /// It looks under the lock of `queue`. A caller that has read there that no shutdown has begun has counted its
  /// start by then, so after the shutdown has begun, no start comes behind a ready answer.
  pub(crate) fn poll_settled(&self, waker: &Waker) -> Poll<()> {
    let waker = waker.clone();
    let (poll, unused) = self.queue.with(|_| {
      self.starts.with(|starts| {
        if starts.count == 0 {
          return (Poll::Ready(()), Some(waker));
        }
        if starts.waiting.iter().any(|registered| registered.will_wake(&waker)) {
          return (Poll::Pending, Some(waker));
        }
        starts.waiting.push(waker);
        (Poll::Pending, None)
      })
    });
    drop(unused);
    poll
  }

  /// Whether a stream of the lane has materialized, now or before.
  pub(crate) fn has_run(&self) -> bool {
    self.run.with(|run| run.is_some())
  }

  /// Aborts the run through its kill switch. Returns whether there was one to abort.
  ///
  /// A run that has ended keeps its own reason, although the association may not have heard of the end yet.
  pub(crate) fn stop(&self, reason: OutboundStopError) -> bool {
    let kill_switch: Option<SharedKillSwitch> = self.run.with(|run| {
      let run = run.as_mut().filter(|run| !run.completed.is_completed())?;
      let kill_switch = run.kill_switch.take()?;
      run.stopping = Some(reason);
      Some(kill_switch)
    });
    let Some(kill_switch) = kill_switch else { return false };
    kill_switch.abort(StreamError::from_error(reason));
    true
  }
}
