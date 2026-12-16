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

//! `StreamTestKit.assertAllStagesStopped` (`StreamTestKit.scala` in
//! `stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl`) and the per-test
//! check of `StreamSpec` (`StreamSpec.scala:46-73`).

use std::{
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::materializer::StreamMaterializer;

use super::time_factor::dilated;

/// `pekko.stream.testkit.all-stages-stopped-timeout`.
const ALL_STAGES_STOPPED_TIMEOUT: Duration = Duration::from_secs(5);
/// Interval between two checks, as `awaitAssert` polls every 100 ms.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Stream test assertions (`org.apache.pekko.stream.testkit.scaladsl.StreamTestKit`).
pub struct StreamTestKit;

impl StreamTestKit {
  /// Runs `block` and then checks that `materializer` retains no active stream boundaries
  /// within `all-stages-stopped-timeout` (5 seconds), scaled by `FRAKTOR_TEST_TIME_FACTOR`.
  ///
  /// This checks [`StreamMaterializer::retained_count`]. Shutdown can drain the registry
  /// before an actor-hosted interpreter finishes its post-stop cleanup.
  ///
  /// Upstream first stops every stream the materializer's supervisor still runs; this
  /// materializer can only stop them all by shutting down, so streams left running before
  /// `block` also fail the assertion.
  ///
  /// # Panics
  ///
  /// Panics if a boundary is still retained when the timeout elapses, or if `block` panics.
  pub fn assert_all_stages_stopped<R>(materializer: &StreamMaterializer, block: impl FnOnce() -> R) -> R {
    Self::assert_all_stages_stopped_within(materializer, ALL_STAGES_STOPPED_TIMEOUT, block)
  }

  /// [`Self::assert_all_stages_stopped`] with `timeout` (scaled by `FRAKTOR_TEST_TIME_FACTOR`) in
  /// place of `all-stages-stopped-timeout`.
  ///
  /// # Panics
  ///
  /// Panics if a boundary is still retained when the timeout elapses, or if `block` panics.
  pub fn assert_all_stages_stopped_within<R>(
    materializer: &StreamMaterializer,
    timeout: Duration,
    block: impl FnOnce() -> R,
  ) -> R {
    let result = block();
    Self::assert_no_running_streams(materializer, dilated(timeout));
    result
  }

  fn assert_no_running_streams(materializer: &StreamMaterializer, timeout: Duration) {
    let start = Instant::now();
    loop {
      let running = materializer.retained_count();
      if running == 0 {
        return;
      }
      let remaining = timeout.saturating_sub(start.elapsed());
      assert!(!remaining.is_zero(), "expected no running streams after {timeout:?}, but {running} still run");
      thread::sleep(remaining.min(POLL_INTERVAL));
    }
  }
}
