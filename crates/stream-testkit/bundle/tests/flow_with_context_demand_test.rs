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

//! Demand-driven behavior of the `FlowWithContext` operators (#1893, review of #2345):
//! each pair is produced for one downstream demand, as Pekko's chain of stages does.

extern crate fraktor_actor;

use std::{
  iter,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{async_time::FlowWithContext, error::StreamError};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeProbe, AsyncTimeSignal};

#[test]
fn limit_after_map_concat_emits_the_pair_within_the_budget_before_failing() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::identity().map_concat(|x| [x, x + 1]).limit(1);
  let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(vec![Ok((1, "one"))], &flow.as_flow());
  probe.request(1).expect_next((1, "one"));
  assert!(probe.next_signal_within(Duration::ZERO).is_none(), "no pair is evaluated without demand");
  probe.request(1);
  assert_eq!(probe.expect_error().to_string(), "limit of 1 reached");
}

#[test]
fn map_concat_expands_lazily_so_take_ends_an_endless_expansion() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::identity().map_concat(|_| 0_i32..).take(1);
  let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(vec![Ok((1, "one"))], &flow.as_flow());
  probe.request(1).expect_next((0, "one")).expect_complete();
}

#[test]
fn take_zero_completes_on_demand_without_pulling_upstream() {
  let pulled = Arc::new(AtomicUsize::new(0));
  let count = pulled.clone();
  let counted = FlowWithContext::<(i32, &str), i32, &str>::identity().map(move |x| {
    count.fetch_add(1, Ordering::SeqCst);
    x
  });
  // The source answers each pull with an element, so a pull of `take(0)` would reach the count.
  let flow = counted.take(0);
  let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(vec![Ok((1, "one"))], &flow.as_flow());
  probe.request(1).expect_complete();
  assert_eq!(pulled.load(Ordering::SeqCst), 0, "take(0) does not pull upstream");
}

#[test]
fn upstream_failure_reaches_downstream_without_demand_through_map_error() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::identity()
    .map_concat(|x| [x, x])
    .map_error(|_| StreamError::from_message("mapped"));
  let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::manual_via(16, &flow.as_flow());
  probe.send_error(StreamError::from_message("boom"));
  match probe.next_signal() {
    | Some(AsyncTimeSignal::Error(error)) => assert_eq!(error.to_string(), "mapped"),
    | other => panic!("expected the mapped failure, got {other:?}"),
  }
}

#[test]
fn take_cancels_upstream_at_once_and_a_later_operator_still_drains_its_buffer() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::identity()
    .take(1)
    .map_concat(|x| [x, x, x])
    .map_error(|_| StreamError::from_message("mapped"));
  let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::manual_via(16, &flow.as_flow());
  probe.request(1);
  probe.send_next((7, "seven")).expect_next((7, "seven"));
  assert!(probe.upstream_cancellation().is_some(), "take cancels upstream when it completes");
  probe.request(2).expect_next((7, "seven")).expect_next((7, "seven")).expect_complete();
}

#[test]
fn upstream_finish_without_demand_does_not_evaluate_the_chain() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::identity()
    .map_concat(|_| iter::once(1).chain(iter::repeat(2)))
    .filter(|x| *x == 1);
  let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(vec![Ok((0, "zero"))], &flow.as_flow());
  probe.request(1).expect_next((1, "zero"));
  assert!(probe.next_signal_within(Duration::ZERO).is_none(), "the finish waits for demand");
}

#[test]
fn a_truncation_after_via_completes_without_waiting_for_what_the_earlier_chain_holds() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::identity()
    .map_concat(|x| [x, x, x])
    .via(FlowWithContext::<(i32, &str), i32, &str>::identity().take(1));
  let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::manual_via(16, &flow.as_flow());
  probe.request(1);
  probe.send_next((5, "five"));
  match (probe.next_signal_within(Duration::ZERO), probe.next_signal_within(Duration::ZERO)) {
    | (Some(AsyncTimeSignal::Next(pair)), Some(AsyncTimeSignal::Complete)) => assert_eq!(pair, (5, "five")),
    | other => panic!("expected the pair and completion without more demand, got {other:?}"),
  }
}
