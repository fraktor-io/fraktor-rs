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

//! The queues and the run of one outbound stream (`Association.scala:77-120`, `205`).

use alloc::vec::Vec;
use core::{
  iter,
  mem::{replace, take},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::framing::StreamId;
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
///
/// With several `outbound-lanes`, the ordinary stream has one queue for each of them. The first queue stands for the
/// whole stream: a claim and a lazy restart are in it only (`attachOutboundStreamRestart`, `Association.scala:926-931`).
/// The others only wait, run, or are removed. When the stream has ended, they keep the queue of the ended run until
/// the first queue starts the stream again.
pub(crate) struct OutboundLane<T> {
  pub(crate) stream: StreamId,
  pub(crate) capacity: usize,
  pub(crate) queue: LockCell<LaneQueue<T>>,
  /// The queues of the second lane and the ones after it.
  more: DropOneByOne<Vec<LockCell<LaneQueue<T>>>>,
  pub(crate) run: LockCell<Option<OutboundRun>>,
  /// Taken inside of `queue`, never around it.
  starts: LockCell<StartsInFlight>,
}

impl<T: Send + 'static> OutboundLane<T> {
  /// Sends the messages of the later lanes to `running`, one queue for each. A removed lane stays removed.
  ///
  /// Returns the messages of the lanes that have stopped already.
  pub(crate) fn run_later_queues(&self, running: &[SendQueueHandle<T>]) -> Vec<LaneQueue<T>> {
    let mut stopped = Vec::new();
    for (queue, running) in self.more.iter().zip(running) {
      let injected = queue.with(|queue| match replace(queue, LaneQueue::Running(running.clone())) {
        | LaneQueue::Waiting(buffer) => running.inject(buffer),
        | other => {
          *queue = other;
          Ok(())
        },
      });
      match injected {
        | Ok(()) => running.wake(),
        | Err(buffer) => stopped.push(LaneQueue::Waiting(buffer)),
      }
    }
    stopped
  }
}

impl<T> OutboundLane<T> {
  /// A stream with `lanes` queues, or none that takes messages for `0`.
  pub(crate) fn new(stream: StreamId, capacity: usize, lanes: usize) -> Self {
    let waiting = || LaneQueue::Waiting(SendQueueBuffer::new(capacity));
    let queue = if lanes == 0 { LaneQueue::Disabled } else { waiting() };
    let more = (1..lanes).map(|_| LockCell::new(SpinLockFactory.new_lock(), waiting())).collect();
    Self {
      stream,
      capacity,
      queue: LockCell::new(SpinLockFactory.new_lock(), queue),
      more: DropOneByOne(more),
      run: LockCell::new(SpinLockFactory.new_lock(), None),
      starts: LockCell::new(SpinLockFactory.new_lock(), StartsInFlight::default()),
    }
  }

  /// The queues in the order of their lanes.
  pub(crate) fn queues(&self) -> impl Iterator<Item = &LockCell<LaneQueue<T>>> {
    iter::once(&self.queue).chain(self.more.iter())
  }

  pub(crate) const fn has_one_queue(&self) -> bool {
    self.more.0.is_empty()
  }

  /// Gives the later lanes new queues in place of the ones of an ended run (`getOrCreateQueueWrapper`,
  /// `Association.scala:871-876`).
  pub(crate) fn renew_later_queues(&self) {
    for queue in self.more.iter() {
      let fresh = LaneQueue::Waiting(SendQueueBuffer::new(self.capacity));
      let unused = queue.with(|queue| match queue {
        | LaneQueue::Running(_) => replace(queue, fresh),
        | _ => fresh,
      });
      drop(unused);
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
      let run = run.as_mut().filter(|run| !run.completed.has_begun_to_end())?;
      let kill_switch = run.kill_switch.take()?;
      run.stopping = Some(reason);
      Some(kill_switch)
    });
    let Some(kill_switch) = kill_switch else { return false };
    kill_switch.abort(StreamError::from_error(reason));
    true
  }
}
