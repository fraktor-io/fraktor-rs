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

//! What tells a waiting caller that a function reference handled a message.

use portable_atomic::AtomicUsize;
use portable_atomic::Ordering;

use crate::kernel::sync::Arc;
use fraktor_actor_port::WakeSignal;

/// Counts the messages that function references of a system have handled,
/// and raises the system's wake signal for each.
///
/// A function reference handles a message on the sender's thread, and a test
/// that waits for it waits in `await_envelope`. The count tells that wait a
/// message has arrived apart from a signal raised for work that is already
/// done.
use core::time::Duration;
pub(crate) struct ArrivalNotice {
  signal: Arc<dyn WakeSignal>,
  count: AtomicUsize,
}

impl ArrivalNotice {
  pub(crate) fn new(signal: Arc<dyn WakeSignal>) -> Self {
    Self { signal, count: AtomicUsize::new(0) }
  }

  /// Records that a function reference handled a message, and wakes the
  /// waiting caller.
  pub(crate) fn notify(&self) {
    self.count.fetch_add(1, Ordering::AcqRel);
    self.signal.notify();
  }

  /// Wakes an attached driver or waiting caller without counting a function
  /// reference delivery.
  pub(crate) fn wake(&self) {
    self.signal.notify();
  }

  /// Returns how many messages function references have handled.
  ///
  /// The count wraps around at the width of a pointer, so a caller may only
  /// compare two counts for equality.
  pub(crate) fn count(&self) -> usize {
    self.count.load(Ordering::Acquire)
  }

  /// Waits on the system's wake signal for at most `max`.
  pub(crate) fn wait(&self, max: Duration) -> bool {
    self.signal.wait(max)
  }
}
