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

//! The producer side of a running send queue (`SendQueue.QueueValue`, `SendQueue.scala:42-44`, `131-151`).

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_stream_kernel::kernel::stage::callback::AsyncCallback;

use super::{SendQueue, SendQueueBuffer, SendQueueError};
use crate::kernel::sync::LockCell;

/// Offers messages to a running [`SendQueueStage`](super::SendQueueStage) and wakes it.
pub(crate) struct SendQueueHandle<T> {
  queue: Arc<LockCell<SendQueue<T>>>,
  wakeup: AsyncCallback<()>,
}

impl<T> Clone for SendQueueHandle<T> {
  fn clone(&self) -> Self {
    Self { queue: Arc::clone(&self.queue), wakeup: self.wakeup.clone() }
  }
}

impl<T: Send + 'static> SendQueueHandle<T> {
  pub(super) const fn new(queue: Arc<LockCell<SendQueue<T>>>, wakeup: AsyncCallback<()>) -> Self {
    Self { queue, wakeup }
  }

  /// Gives the stage the queue it takes the messages from. The caller calls [`wake`](Self::wake) after it.
  ///
  /// # Errors
  ///
  /// Returns `buffer` when the stage has stopped already.
  pub(crate) fn inject(&self, buffer: SendQueueBuffer<T>) -> Result<(), SendQueueBuffer<T>> {
    let mut buffer = Some(buffer);
    self.queue.with(|queue| {
      if queue.is_enabled() && queue.queue.is_none() {
        queue.queue = buffer.take();
        queue.need_wakeup = true;
      }
    });
    buffer.map_or(Ok(()), Err)
  }

  /// Lets the stage look at its queue.
  pub(crate) fn wake(&self) {
    self.wakeup.invoke(());
  }

  /// Adds `message` to the queue and wakes the stage when it waits.
  ///
  /// # Errors
  ///
  /// Returns `message` when the queue is full or the stage has stopped.
  pub(crate) fn offer(&self, message: T) -> Result<(), (SendQueueError, T)> {
    let (offered, wakes) = self.queue.with(|queue| (queue.offer(message), queue.take_wakeup()));
    if wakes {
      self.wake();
    }
    offered
  }
}
