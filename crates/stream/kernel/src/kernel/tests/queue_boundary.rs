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

//! In-memory boundary for an actor system driven by the replay.

use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::executor::ShardBoundary;

pub(crate) struct QueueBoundary {
  epoch: Instant,
}

impl QueueBoundary {
  pub(crate) fn new() -> Self {
    Self { epoch: Instant::now() }
  }
}

impl ShardBoundary for QueueBoundary {
  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.epoch.elapsed())
  }
}
