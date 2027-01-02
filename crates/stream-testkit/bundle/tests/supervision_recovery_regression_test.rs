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
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamError},
  operators::{
    recover::{RecoverSource, RecoverWithStage},
    sink::ForeachSink,
  },
  stage::CancellationStrategy,
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use super::{stream_system::StreamSystem, test_actor::TestActor};

fn ex() -> StreamError {
  StreamError::from_message("ex")
}

#[test]
fn switched_alternative_completes_after_its_last_element_without_more_demand() {
  let recover = RecoverWithStage::new(|_| Some(RecoverSource::from_graph(|| [Ok(1)].into_iter())));
  LinearStreamProbe::<i32, i32>::scripted(vec![Err(ex())], vec![Arc::new(recover)], &Attributes::none())
    .request(1)
    .expect_next(1)
    .expect_complete();
}

#[test]
fn immediately_failing_alternatives_do_not_grow_the_stack() {
  let recover =
    RecoverWithStage::<i32>::with_retries(100_000, |_| Some(RecoverSource::from_graph(|| [Err(ex())].into_iter())));
  let mut probe =
    LinearStreamProbe::<i32, i32>::scripted(vec![Err(ex())], vec![Arc::new(recover)], &Attributes::none());
  probe.request(1);
  assert_eq!(probe.expect_error().to_string(), "ex");
}

#[test]
fn foreach_sink_resumes_under_the_inherited_supervision_strategy() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let record = seen.clone();
  let sink = ForeachSink::new(move |x: i32| {
    assert_ne!(x, 2, "boom");
    record.lock().unwrap().push(x);
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let (_probe, completion) =
    LinearStreamProbe::<i32, i32>::scripted_to_sink(vec![Ok(1), Ok(2), Ok(3)], Vec::new(), &sink, &Attributes::none());
  assert_eq!(*seen.lock().unwrap(), vec![1, 3]);
  assert_eq!(completion.value().map(|r| r.map_err(|e| e.to_string())), Some(Ok(())));
}

/// Taps the elements 1 to 3 with a procedure that panics for 2, and answers for which ones it was called.
fn tapped_under(decider: SupervisionDecider) -> Vec<i32> {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<i32>::new());
  let calls = Arc::new(Mutex::new(Vec::new()));
  let record = calls.clone();
  let tapped = Source::from_vec(vec![1, 2, 3])
    .wire_tap_foreach(move |x| {
      record.lock().unwrap().push(x);
      assert_ne!(x, 2, "tap");
    })
    .with_attributes(Attributes::supervision_strategy(decider));
  let end = tapped.run_with(&Sink::foreach(test_actor.tell_element()), &mat).expect("the stream runs");
  let _end = test_actor.tell_end_of(end);
  for element in 1..=3 {
    test_actor.expect_element(&element);
  }
  test_actor.expect_success();
  let calls = calls.lock().unwrap().clone();
  calls
}

#[test]
fn wire_tap_keeps_calling_the_tap_under_resume() {
  assert_eq!(tapped_under(SupervisionDecider::resuming()), [1, 2, 3]);
  assert_eq!(tapped_under(SupervisionDecider::restarting()), [1, 2, 3]);
}

#[test]
fn wire_tap_does_not_call_the_tap_again_under_stop() {
  assert_eq!(tapped_under(SupervisionDecider::stopping()), [1, 2]);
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
  let sink = ForeachSink::new(|x: i32| assert_ne!(x, 1, "element"))
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::new(|_| panic!("decider"))));
  let (_probe, completion) =
    LinearStreamProbe::<i32, i32>::scripted_to_sink(vec![Ok(1), Ok(2)], Vec::new(), &sink, &Attributes::none());
  assert_eq!(completion.value().map(|r| r.map_err(|e| e.to_string())), Some(Err(String::from("decider"))));
}

#[test]
fn wire_tap_with_a_panicking_decider_only_detaches_the_tap() {
  assert_eq!(tapped_under(SupervisionDecider::new(|_| panic!("decider"))), [1, 2]);
}

#[test]
fn run_to_seq_after_shutdown_stops_instead_of_looping() {
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(vec![0; 300_000], Vec::new());
  probe.request(1);
  probe.shutdown();
  let error = probe.run_to_seq().expect_err("the shutdown fails the subscriber");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "{error:?}");
  let outcome = catch_unwind(AssertUnwindSafe(|| probe.run_to_seq()));
  assert!(outcome.is_err(), "a finished interpreter is not executed again");
}
