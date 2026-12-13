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

//! Regression tests for review findings on PR #2280 (#1889): `recoverWith` alternatives,
//! supervised `Sink.foreach` / `wireTap`, and per-inlet `AfterDelay` timers.

extern crate fraktor_actor;

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{FlowStage, ForeachSink, RecoverSource, RecoverWithStage, WireTapStage},
  stage::CancellationStrategy,
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

fn ex() -> StreamError {
  StreamError::from_message("ex")
}

#[test]
fn switched_alternative_completes_after_its_last_element_without_more_demand() {
  let recover = RecoverWithStage::new(|_| Some(RecoverSource::from_graph([Ok(1)].into_iter())));
  LinearStreamProbe::<i32, i32>::scripted(vec![Err(ex())], vec![Box::new(recover)], &Attributes::none())
    .request(1)
    .expect_next(1)
    .expect_complete();
}

#[test]
fn immediately_failing_alternatives_do_not_grow_the_stack() {
  let recover =
    RecoverWithStage::<i32>::with_retries(100_000, |_| Some(RecoverSource::from_graph([Err(ex())].into_iter())));
  let mut probe =
    LinearStreamProbe::<i32, i32>::scripted(vec![Err(ex())], vec![Box::new(recover)], &Attributes::none());
  probe.request(1);
  assert_eq!(probe.expect_error().to_string(), "ex");
}

#[test]
fn foreach_sink_resumes_under_the_inherited_supervision_strategy() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let outcome: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
  let (record, done) = (seen.clone(), outcome.clone());
  let sink = ForeachSink::new(
    move |x: i32| {
      assert_ne!(x, 2, "boom");
      record.lock().unwrap().push(x);
    },
    move |result| *done.lock().unwrap() = Some(result.map_err(|e| e.to_string())),
  )
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let _probe = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    vec![Ok(1), Ok(2), Ok(3)],
    Vec::new(),
    Box::new(sink),
    &Attributes::none(),
  );
  assert_eq!(*seen.lock().unwrap(), vec![1, 3]);
  assert_eq!(*outcome.lock().unwrap(), Some(Ok(())));
}

#[test]
fn wire_tap_keeps_calling_the_tap_under_resume() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let record = seen.clone();
  let tap = WireTapStage::new(move |x: &i32| {
    assert_ne!(*x, 2, "tap");
    record.lock().unwrap().push(*x);
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  LinearStreamProbe::<i32, i32>::from_elements(vec![1, 2, 3], vec![Box::new(tap) as Box<dyn FlowStage>])
    .request(3)
    .expect_next_n([1, 2, 3])
    .expect_complete();
  assert_eq!(*seen.lock().unwrap(), vec![1, 3]);
}

#[test]
fn after_delay_timers_fire_per_inlet() {
  let attributes = Attributes::cancellation_strategy(CancellationStrategy::after_delay(
    Duration::from_millis(500),
    CancellationStrategy::CompleteStage,
  ));
  let mut probe = LinearStreamProbe::<i32, i32>::manual(Vec::new(), &attributes);
  probe.request(1).cancel(None);
  assert!(!probe.upstream_cancelled(), "the cancellation waits for its own timer");
  assert_eq!(probe.fire_cancellation_timers(), 1);
  assert!(probe.upstream_cancelled());
  assert!(probe.expect_cancellation().is_none());
  assert!(probe.upstream_cancelled(), "reading the notice keeps the cancelled state");
  assert_eq!(probe.fire_cancellation_timers(), 0);
}

#[test]
fn foreach_sink_reports_a_panicking_decider_as_the_failure() {
  let outcome: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
  let done = outcome.clone();
  let sink = ForeachSink::new(
    |x: i32| assert_ne!(x, 1, "element"),
    move |result| *done.lock().unwrap() = Some(result.map_err(|e| e.to_string())),
  )
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::new(|_| panic!("decider"))));
  let _probe = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    vec![Ok(1), Ok(2)],
    Vec::new(),
    Box::new(sink),
    &Attributes::none(),
  );
  assert_eq!(*outcome.lock().unwrap(), Some(Err(String::from("decider"))));
}

#[test]
fn wire_tap_with_a_panicking_decider_only_detaches_the_tap() {
  let tap = WireTapStage::new(|_: &i32| panic!("tap"))
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::new(|_| panic!("decider"))));
  LinearStreamProbe::<i32, i32>::from_elements(vec![1, 2], vec![Box::new(tap) as Box<dyn FlowStage>])
    .request(2)
    .expect_next_n([1, 2])
    .expect_complete();
}

#[test]
fn run_to_seq_after_shutdown_stops_instead_of_looping() {
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(vec![0; 300_000], Vec::new());
  probe.request(1);
  probe.shutdown();
  let outcome = catch_unwind(AssertUnwindSafe(|| probe.run_to_seq()));
  assert!(outcome.is_err(), "a finished interpreter is not executed again");
}
