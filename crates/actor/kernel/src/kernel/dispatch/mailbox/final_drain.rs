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

//! The last drain of a queue, which waits for no sender.

use alloc::vec::Vec;

use portable_atomic::{fence, AtomicBool, Ordering};

use crate::kernel::{dispatch::message_queue::MessageQueue, message::Envelope};

/// Whether the closer of a queue has drained it for the last time.
///
/// Pekko's `cleanUp` drains the queue of a closed mailbox and waits for no
/// sender (`Mailbox.scala:354-370`, `:542-551`). A sender may still be inside
/// a queue that does not [close on its drain](MessageQueue::closes_on_drain),
/// and that sender may be the closer itself, further out on its call stack: a
/// queue of the user may stop its own actor, or end the system, from its
/// `enqueue`. So the closer publishes that it has drained, and a sender that
/// comes out of the queue later takes what is late to dead letters.
///
/// `specs/impl/mailbox_send_admission_impl.qnt` describes the steps.
pub(crate) struct FinalDrain(AtomicBool);

impl FinalDrain {
  pub(crate) const fn new() -> Self {
    Self(AtomicBool::new(false))
  }

  /// Returns whether the closer has drained the queue.
  pub(crate) fn has_run(&self) -> bool {
    self.0.load(Ordering::SeqCst)
  }

  /// Drains `queue` for its closer, which has turned later senders away.
  pub(crate) fn run(&self, queue: &dyn MessageQueue) -> Vec<Envelope> {
    let mut drained = queue.drain();
    self.0.store(true, Ordering::SeqCst);
    // Pairs with the fence in `take_late`: either this sees the envelope of a
    // sender, or that sender sees the mark.
    fence(Ordering::SeqCst);
    if !queue.closes_on_drain() && queue.has_messages() {
      drained.extend(queue.drain());
    }
    drained
  }

  /// Takes what is on `queue` after its last drain, for a sender that has just
  /// put an envelope there. Returns nothing before that drain. A queue that
  /// closes on its drain needs no such look.
  pub(crate) fn take_late(&self, queue: &dyn MessageQueue) -> Vec<Envelope> {
    fence(Ordering::SeqCst);
    if !self.has_run() {
      return Vec::new();
    }
    let late = queue.drain();
    queue.wake_waiting_senders();
    late
  }
}
