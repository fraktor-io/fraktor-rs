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

//! The boundary of a system that has no threads of its own.

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{supervision::FailureCatcher, WakeSignal};

/// A [`ChannelBoundary`] that gives the dispatchers no threads, as the boundary of a `no_std` target
/// does. Whoever drives the system runs its actors and its tasks.
#[derive(Default)]
pub(crate) struct ThreadlessBoundary(ChannelBoundary);

impl ShardBoundary for ThreadlessBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.0.wake_signal()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}
