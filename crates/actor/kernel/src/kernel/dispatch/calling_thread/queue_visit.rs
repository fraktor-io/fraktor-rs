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

//! The hold of a sender on the queue of its context (#2882).

use core::ops::Deref;

use super::ContextQueues;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::sync::Arc;

/// Keeps the queue of a context registered while its holder may put an envelope
/// there or waits for room in it.
///
/// Without it, a sweep that found the queue drained could forget it between the
/// lookup and the enqueue, and no gather or close would find the envelope.
pub(crate) struct QueueVisit<'a> {
  queues: &'a ContextQueues,
  context: usize,
  queue: Arc<dyn MessageQueue>,
}

impl<'a> QueueVisit<'a> {
  /// Holds `queue`, for which `queues` has counted this visit.
  pub(super) fn new(queues: &'a ContextQueues, context: usize, queue: Arc<dyn MessageQueue>) -> Self {
    Self { queues, context, queue }
  }
}

impl Deref for QueueVisit<'_> {
  type Target = dyn MessageQueue;

  fn deref(&self) -> &Self::Target {
    &*self.queue
  }
}

impl Drop for QueueVisit<'_> {
  fn drop(&mut self) {
    self.queues.leave(self.context);
  }
}
