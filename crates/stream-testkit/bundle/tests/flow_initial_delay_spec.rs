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

//! Port of `stream-tests/.../scaladsl/FlowInitialDelaySpec.scala` (`initialDelay`, #1893).
//!
//! The original waits on the wall clock; here the probe's clock is advanced by hand.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::async_time::{
  timers::{InitialDelayStage, InitialTimeoutStage, StreamTimeoutError},
  StageTimerRegistry,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn initial_delay(delay: Duration) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |id, i, o, r: &StageTimerRegistry| InitialDelayStage::new(delay).build_stage_logic(id, i, o, r))
  }
}

#[test]
fn flow_initial_delay_must_work_with_zero_delay() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements((1..=10).map(Ok).collect(), initial_delay(Duration::ZERO));
  probe.request(u64::MAX / 2);
  assert_eq!(probe.receive_within(Duration::from_secs(1), 100), (1..=10).collect::<Vec<_>>());
  probe.expect_complete();
}

#[test]
fn flow_initial_delay_must_delay_elements_by_the_specified_time_but_not_more() {
  let delayed_then_timeout = |delay: Duration, timeout: Duration| {
    move |chain: AsyncTimeChain| {
      initial_delay(delay)(chain)
        .via(move |id, i, o, r: &StageTimerRegistry| InitialTimeoutStage::new(timeout).build_stage_logic(id, i, o, r))
    }
  };
  let mut too_late = AsyncTimeProbe::<i32, i32>::from_elements(
    (1..=10).map(Ok).collect(),
    delayed_then_timeout(Duration::from_secs(2), Duration::from_secs(1)),
  );
  too_late.request(u64::MAX / 2);
  match too_late.next_signal_within(Duration::from_secs(2)) {
    | Some(AsyncTimeSignal::Error(error)) => assert!(error.downcast_ref::<StreamTimeoutError>().is_some(), "{error}"),
    | other => panic!("expected the initial timeout, got {other:?}"),
  }
  let mut in_time = AsyncTimeProbe::<i32, i32>::from_elements(
    (1..=10).map(Ok).collect(),
    delayed_then_timeout(Duration::from_secs(1), Duration::from_secs(2)),
  );
  in_time.request(u64::MAX / 2);
  assert_eq!(in_time.receive_within(Duration::from_secs(2), 100), (1..=10).collect::<Vec<_>>());
  in_time.expect_complete();
}

#[test]
fn flow_initial_delay_must_properly_ignore_timer_while_backpressured() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements((1..=10).map(Ok).collect(), initial_delay(ms(500)));
  probe.expect_no_message(ms(1500));
  probe.request(20).expect_next_n(1..=10);
  probe.expect_complete();
}
