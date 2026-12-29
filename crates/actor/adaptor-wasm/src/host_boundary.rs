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

//! The system's boundary on the host thread.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::WakeSignal;

use crate::{lock::lock, Host, HostWakeSignal};

#[derive(Default)]
struct Queue {
  envelopes: VecDeque<Envelope>,
  closed: bool,
}

/// Reads time from the host and raises the shared [`HostWakeSignal`].
pub struct HostBoundary {
  host: Arc<dyn Host>,
  signal: Arc<HostWakeSignal>,
  queue: Mutex<Queue>,
}

impl HostBoundary {
  /// Creates a boundary backed by `host` and `signal`.
  pub fn new(host: Arc<dyn Host>, signal: Arc<HostWakeSignal>) -> Self {
    Self { host, signal, queue: Mutex::default() }
  }
}

impl ShardBoundary for HostBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.host.now())
  }

  /// The host thread is the only execution context.
  fn reentry_context_id(&self) -> Option<usize> {
    Some(1)
  }

  /// The one executor of the host brings the end of the system about, so a caller that
  /// waited for it would wait for itself.
  fn may_block_caller(&self) -> bool {
    false
  }

  fn post(&self, envelope: Envelope) {
    {
      let mut queue = lock(&self.queue);
      if queue.closed {
        return;
      }
      queue.envelopes.push_back(envelope);
    }
    self.signal.notify();
  }

  fn poll(&self) -> Option<Envelope> {
    lock(&self.queue).envelopes.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !lock(&self.queue).envelopes.is_empty()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::clone(&self.signal) as Arc<dyn WakeSignal>)
  }

  fn close(&self) {
    lock(&self.queue).closed = true;
    self.signal.notify();
  }

  fn is_closed(&self) -> bool {
    lock(&self.queue).closed
  }
}
