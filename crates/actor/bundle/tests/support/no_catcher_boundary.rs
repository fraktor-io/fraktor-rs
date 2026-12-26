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

use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;

/// A boundary without a failure catcher, so that a panic leaves the run as a
/// fatal error leaves Pekko's.
pub struct NoCatcherBoundary(ChannelBoundary);

impl NoCatcherBoundary {
  pub fn new() -> Self {
    Self(ChannelBoundary::new())
  }
}

impl ShardBoundary for NoCatcherBoundary {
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

  fn is_closed(&self) -> bool {
    self.0.is_closed()
  }

  fn close(&self) {
    self.0.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }
}
