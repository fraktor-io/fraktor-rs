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

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::framing::StreamId;

use super::OutboundRun;
use crate::kernel::{
  artery::send_queue::{SendQueueBuffer, SendQueueHandle},
  sync::LockCell,
};

/// Where the messages of a stream go.
pub(super) enum LaneQueue<T> {
  /// To a queue that the stream gets when it has started (`QueueWrapperImpl`).
  Waiting(SendQueueBuffer<T>),
  /// To an empty queue. The first message starts the stream (`LazyQueueWrapper`).
  Lazy(SendQueueBuffer<T>),
  /// To the running stream.
  Running(SendQueueHandle<T>),
  /// Nowhere, because there are no large message destinations (`DisabledQueueWrapper`).
  Disabled,
  /// Nowhere, because the association was removed (`RemovedQueueWrapper`).
  Removed,
}

/// One outbound stream.
pub(super) struct OutboundLane<T> {
  pub(super) stream: StreamId,
  pub(super) capacity: usize,
  pub(super) queue: LockCell<LaneQueue<T>>,
  pub(super) run: LockCell<Option<OutboundRun>>,
}

impl<T> OutboundLane<T> {
  pub(super) fn new(stream: StreamId, capacity: usize, is_enabled: bool) -> Self {
    let queue = if is_enabled { LaneQueue::Waiting(SendQueueBuffer::new(capacity)) } else { LaneQueue::Disabled };
    Self {
      stream,
      capacity,
      queue: LockCell::new(SpinLockFactory.new_lock(), queue),
      run: LockCell::new(SpinLockFactory.new_lock(), None),
    }
  }
}
