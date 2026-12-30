// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which delays and intervals `Source.tick` takes. `TickSourceSpec.scala` has no case for them.
//!
//! The scheduler refuses an interval of zero and takes an initial delay of zero
//! (`LightArrayRevolverScheduler.scala:127-132,223-227,242-246`).

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, ScheduleError};
use fraktor_stream_kernel::kernel::dsl::{Sink, Source};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSubscriber};

use crate::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

/// Runs `source` on a system of its own and hands its receiver to `test`. All stages stop.
fn run<M: Send + 'static>(source: Source<&'static str, M>, test: impl FnOnce(&TestSubscriber<&'static str>, M)) {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let c = TestSubscriber::manual_probe();
    let value = source.to(Sink::from_subscriber(c.clone())).run(&mat).expect("the stream runs");
    test(&c, value);
  });
}

/// `preStart` throws what the scheduler throws (`GraphStages.scala:260`).
#[test]
fn an_interval_of_zero_fails_the_stream() {
  for initial_delay in [Duration::ZERO, dilated(Duration::from_millis(100))] {
    run(Source::tick(initial_delay, Duration::ZERO, "tick"), |c, cancellable| {
      c.expect_subscription().request(1).expect("request");
      let error = c.expect_error();
      assert!(matches!(error.downcast_ref(), Some(ScheduleError::InvalidPeriod(_))), "{error:?}");
      assert!(!cancellable.is_cancelled());
    });
  }
}

/// `preStart` does not reach the scheduler (`GraphStages.scala:259-260`).
#[test]
fn a_source_cancelled_before_its_start_completes_with_an_interval_of_zero() {
  let cancelled_at_once = |cancellable: Arc<dyn Cancellable>| assert!(cancellable.cancel());
  run(Source::tick(Duration::ZERO, Duration::ZERO, "tick").map_materialized_value(cancelled_at_once), |c, ()| {
    c.expect_subscription().request(1).expect("request");
    c.expect_complete();
  });
}

#[test]
fn an_initial_delay_of_zero_is_valid() {
  // A tick meets no demand if the demand comes late, so the interval bounds the wait for the next one.
  run(Source::tick(Duration::ZERO, dilated(Duration::from_millis(100)), "tick"), |c, cancellable| {
    c.expect_subscription().request(2).expect("request");
    c.expect_next("tick");
    c.expect_next("tick");
    assert!(cancellable.cancel());
    c.expect_complete();
  });
}
