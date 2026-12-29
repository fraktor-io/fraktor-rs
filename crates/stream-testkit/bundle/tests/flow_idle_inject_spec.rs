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

//! Port of `stream-tests/.../scaladsl/FlowIdleInjectSpec.scala` (`keepAlive`, #1893).
//!
//! The original runs with `initial-input-buffer-size = 2` on the wall clock; here the probe's
//! upstream has an input buffer of 2 and its clock is advanced by hand.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::async_time::{timers::KeepAliveStage, StageTimerRegistry};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn keep_alive(timeout: Duration) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |id, i, o, r: &StageTimerRegistry| KeepAliveStage::new(timeout, || 0).build_stage_logic(id, i, o, r))
  }
}

/// `grouped(1000).runWith(Sink.head)` awaited for 3 seconds.
fn run_grouped(probe: &mut AsyncTimeProbe<i32, i32>) -> Vec<i32> {
  probe.request(u64::MAX / 2);
  let mut elements = Vec::new();
  loop {
    match probe.next_signal_within(Duration::from_secs(3)) {
      | Some(AsyncTimeSignal::Next(element)) => elements.push(element),
      | Some(AsyncTimeSignal::Complete) => return elements,
      | other => panic!("unexpected {other:?} after {elements:?}"),
    }
  }
}

#[test]
fn keep_alive_must_not_emit_additional_elements_if_upstream_is_fast_enough() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements((1..=10).map(Ok).collect(), keep_alive(ms(1000)));
  assert_eq!(run_grouped(&mut probe), (1..=10).collect::<Vec<_>>());
}

#[test]
fn keep_alive_must_emit_elements_periodically_after_silent_periods() {
  // Source(1 to 5) ++ Source(6 to 10).initialDelay(2.second): the second source starts its
  // delay when the stream is materialized, so 6 to 10 become available at 2 seconds.
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements_then_manual((1..=5).collect(), 16, keep_alive(ms(600)));
  probe.request(u64::MAX / 2);
  probe.advance(ms(2000));
  for n in 6..=10 {
    probe.send_next(n);
  }
  probe.send_complete();
  assert_eq!(run_grouped(&mut probe), vec![1, 2, 3, 4, 5, 0, 0, 0, 6, 7, 8, 9, 10]);
}

#[test]
fn keep_alive_must_immediately_pull_upstream() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, keep_alive(ms(1000)));
  probe.request(1);
  probe.send_next(1).expect_next(1);
  probe.send_complete().expect_complete();
}

#[test]
fn keep_alive_must_immediately_pull_upstream_after_busy_period() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements_then_manual((1..=10).collect(), 2, keep_alive(ms(1000)));
  probe.request(10).expect_next_n(1..=10);
  probe.request(1);
  probe.send_next(1).expect_next(1);
  probe.send_complete().expect_complete();
}

#[test]
fn keep_alive_must_work_if_timer_fires_before_initial_request() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, keep_alive(ms(1000)));
  probe.expect_no_message(ms(1500));
  probe.request(1).expect_next(0);
  probe.send_complete().expect_complete();
}

#[test]
fn keep_alive_must_work_if_timer_fires_before_initial_request_after_busy_period() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements_then_manual((1..=10).collect(), 2, keep_alive(ms(1000)));
  probe.request(10).expect_next_n(1..=10);
  probe.expect_no_message(ms(1500));
  probe.request(1).expect_next(0);
  probe.send_complete().expect_complete();
}

#[test]
fn keep_alive_must_prefer_upstream_element_over_injected() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, keep_alive(ms(1000)));
  probe.expect_no_message(ms(1500));
  probe.send_next(1).expect_no_message(ms(500));
  probe.request(1).expect_next(1);
  probe.send_complete().expect_complete();
}

#[test]
fn keep_alive_must_prefer_upstream_element_over_injected_after_busy_period() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements_then_manual((1..=10).collect(), 2, keep_alive(ms(1000)));
  probe.request(10).expect_next_n(1..=10);
  probe.expect_no_message(ms(1500));
  probe.send_next(1).expect_no_message(ms(500));
  probe.request(1).expect_next(1);
  probe.send_complete().expect_complete();
}

#[test]
fn keep_alive_must_reset_deadline_properly_after_injected_element() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, keep_alive(ms(1000)));
  probe.request(2).expect_no_message(ms(500)).expect_next(0);
  probe.expect_no_message(ms(500)).expect_next(0);
}

#[test]
fn keep_alive_must_not_inject_idle_element_before_timeout_elapses_from_stream_start() {
  // The stages start 500 ms after they were created: the deadline counts from `preStart`.
  let timeout = ms(500);
  let start_delay = ms(500);
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_start_delay(2, start_delay, keep_alive(timeout));
  probe.expect_no_message(timeout - ms(200));
  probe.request(1).expect_next(0);
  assert!(probe.elapsed() >= start_delay + timeout, "injected after {:?}", probe.elapsed());
  probe.send_complete().expect_complete();
}

#[test]
fn keep_alive_must_not_inject_prematurely_when_materialization_is_delayed_under_load() {
  // 30 streams of `Source.maybe.keepAlive(300 ms, () => 0).takeWithin(1200 ms)` into
  // `Sink.headOption`: each receives the injected 0 after the timeout.
  let timeout = ms(300);
  for _ in 0..30 {
    let start_delay = timeout * 2;
    let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_start_delay(2, start_delay, keep_alive(timeout));
    probe.request(1);
    assert!(probe.next_signal_within(Duration::ZERO).is_none(), "must not inject upon materialization");
    let head = match probe.next_signal_within(timeout * 4) {
      | Some(AsyncTimeSignal::Next(element)) => Some(element),
      | None => None,
      | other => panic!("unexpected {other:?}"),
    };
    assert_eq!(head, Some(0));
    assert!(probe.elapsed() >= start_delay + timeout, "injected after {:?}", probe.elapsed());
  }
}
