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

//! The parts of a system that only a replay drives, so that nothing happens between two steps.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};

/// A clock that moves when a replay says so.
#[derive(Clone, Default)]
pub(crate) struct HandClock(Arc<AtomicU64>);

impl HandClock {
  pub(crate) fn pass(&self, time: Duration) {
    let millis = u64::try_from(time.as_millis()).expect("a short time");
    self.0.fetch_add(millis, Ordering::SeqCst);
  }
}

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

/// A boundary without background threads, so `run_until_idle` drives every actor and
/// detached future turn deterministically on the calling thread.
pub(crate) struct ManualBoundary(ChannelBoundary);

impl ManualBoundary {
  pub(crate) fn new() -> Self {
    Self(ChannelBoundary::new())
  }
}

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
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
