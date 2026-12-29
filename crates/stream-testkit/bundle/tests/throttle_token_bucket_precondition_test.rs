// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The throttle fails where the token bucket's preconditions do not hold.
//!
//! `TokenBucket` refuses a negative capacity or cost with a
//! `TokenBucketError`. In the original, the `IllegalArgumentException` it
//! throws is raised inside `createLogic` or `onPush` and fails the stream
//! (`Throttle.scala:63`, `91`), so the stage fails with the bucket's error. Not ports of Pekko cases.

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::timing::token_bucket::TokenBucketError;
use fraktor_stream_kernel::kernel::{
  async_time::{
    throttle::{ThrottleMode::Shaping, ThrottleStage},
    ManualClock, SharedClock, StageTimerRegistry,
  },
  error::StreamError,
};
use fraktor_stream_testkit::testkit::async_time::AsyncTimeProbe;

#[test]
fn a_negative_burst_in_shaping_mode_fails_the_build() {
  let stage = ThrottleStage::<i32>::per_element(1, Duration::from_millis(100), -5, Shaping).expect("valid rate");
  let registry = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
  let Err(error) = stage.build_stage_logic(0, 0, 1, &registry) else {
    panic!("a negative burst must not build");
  };
  assert_eq!(error.downcast_ref::<TokenBucketError>(), Some(&TokenBucketError::NegativeCapacity(-5)));
}

#[test]
fn a_negative_cost_fails_the_stage() {
  let stage = ThrottleStage::new(1, Duration::from_millis(100), 5, |_: &i32| Ok::<i32, StreamError>(-1), Shaping)
    .expect("valid rate");
  let error = AsyncTimeProbe::<i32, i32>::from_elements(vec![Ok(1)], move |chain| {
    chain.via(Box::new(move |id, in_conn, out_conn, registry: &StageTimerRegistry| {
      stage.build_stage_logic(id, in_conn, out_conn, registry).expect("throttle logic")
    }))
  })
  .request(1)
  .expect_error();
  assert_eq!(error.downcast_ref::<TokenBucketError>(), Some(&TokenBucketError::NegativeCost(-1)));
}
