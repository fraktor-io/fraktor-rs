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

//! Monotonic Tokio clock implementing [`RemoteClockPort`].

use fraktor_remote_port::RemoteClockPort;
use tokio::time::Instant;

/// Monotonic clock anchored at construction time on Tokio's time source.
#[derive(Debug, Clone, Copy)]
pub struct TokioRemoteClock(Instant);

impl TokioRemoteClock {
  /// Creates a new monotonic clock anchored at the current Tokio instant.
  #[must_use]
  pub fn new() -> Self {
    Self(Instant::now())
  }
}

impl Default for TokioRemoteClock {
  fn default() -> Self {
    Self::new()
  }
}

impl RemoteClockPort for TokioRemoteClock {
  fn now_nanos(&self) -> u64 {
    u64::try_from(self.0.elapsed().as_nanos()).unwrap_or(u64::MAX)
  }
}
