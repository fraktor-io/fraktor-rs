// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! `LinearStreamProbe::shutdown` ends every boundary of the island that is still open, and nothing else
//! (`GraphInterpreterShell.tryAbort`, `ActorGraphInterpreter.scala:887-929`, #4219).

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, AbruptTerminationError, StreamError},
  operators::{
    basic_sources_sinks::{HeadSink, NeverSource},
    recover::RecoverStage,
    BufferStage, FlowStage, MapStage, OverflowStrategy,
  },
  stage::CancellationStrategy,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal, UpstreamSignal};

type Probe = LinearStreamProbe<i32, i32>;
type Operator = Arc<dyn FlowStage<Mat = NotUsed>>;

const FALLBACK: i32 = -1;

fn map() -> Operator {
  Arc::new(MapStage::new(|element: i32| element))
}

fn recover() -> Operator {
  Arc::new(RecoverStage::new(|_| Some(FALLBACK)))
}

fn boom() -> StreamError {
  StreamError::from_message("boom")
}

fn manual(operators: Vec<Operator>) -> Probe {
  Probe::manual(operators, &Attributes::none())
}

fn is_abrupt(error: &StreamError) -> bool {
  error.downcast_ref::<AbruptTerminationError>().is_some()
}

/// The subscriber got the reason of the shutdown, and that once.
fn expect_abrupt_end(probe: &mut Probe) {
  let error = probe.expect_error();
  assert!(is_abrupt(&error), "{error:?}");
  probe.expect_no_message();
}

/// The publisher got one cancellation, and no cause with it, as `onInternalError` calls `cancel()`.
fn expect_cancelled_publisher(probe: &mut Probe) {
  assert!(probe.expect_cancellation().is_none(), "`NoMoreElementsNeeded`");
  assert!(probe.upstream_cancelled());
  probe.expect_no_upstream_message();
}

/// The source behind the probe is a stage of the island, so that the shutdown cancels nobody.
fn expect_no_cancellation(probe: &mut Probe) {
  assert!(!probe.upstream_cancelled());
  while let Some(signal) = probe.poll_upstream_signal() {
    assert!(matches!(signal, UpstreamSignal::Request), "{signal:?}");
  }
}

#[test]
fn a_running_source_of_elements_fails_the_subscriber() {
  let mut probe = Probe::from_elements(vec![1, 2], Vec::new());
  probe.request(1).expect_next(1);
  probe.shutdown();
  expect_abrupt_end(&mut probe);
  expect_no_cancellation(&mut probe);
}

#[test]
fn the_elements_before_the_shutdown_come_before_the_failure() {
  let mut probe = Probe::from_elements(vec![1, 2, 3], Vec::new());
  probe.request(2);
  probe.shutdown();
  probe.expect_next(1).expect_next(2);
  expect_abrupt_end(&mut probe);
}

#[test]
fn every_source_inside_the_island_fails_the_subscriber() {
  let none = Attributes::none();
  let probes: [(&str, Probe); 4] = [
    ("scripted", Probe::scripted(vec![Ok(1), Err(boom())], Vec::new(), &none)),
    ("scripted_flow", Probe::scripted_flow(vec![Ok(1), Ok(2)], &MapStage::new(|element: i32| element), &none).0),
    ("from_source_stage", Probe::from_source_stage(&NeverSource, Vec::new(), &none).0),
    ("from_elements", Probe::from_elements(vec![1, 2], Vec::new())),
  ];
  for (constructor, mut probe) in probes {
    probe.request(1);
    probe.shutdown();
    let mut signals = Vec::new();
    while let Some(signal) = probe.poll_signal() {
      signals.push(signal);
    }
    let Some(ProbeSignal::Error(error)) = signals.pop() else { panic!("{constructor}: no failure") };
    assert!(is_abrupt(&error), "{constructor}: {error:?}");
    assert!(signals.iter().all(|signal| matches!(signal, ProbeSignal::Next(1))), "{constructor}: {signals:?}");
  }
}

// `ActorGraphInterpreterSpec.scala:370-413` stops a stream that has no input boundary.
#[test]
fn a_recovering_operator_sees_no_failure_without_an_input_boundary() {
  let mut probe = Probe::from_elements(vec![1, 2], vec![recover()]);
  probe.request(1).expect_next(1);
  probe.shutdown();
  expect_abrupt_end(&mut probe);
  let (mut probe, _) = Probe::from_source_stage(&NeverSource, vec![recover()], &Attributes::none());
  probe.request(1).shutdown();
  expect_abrupt_end(&mut probe);
}

#[test]
fn a_stream_that_nobody_has_pulled_fails_as_well() {
  for operators in [Vec::new(), vec![map(), map(), map()]] {
    let mut probe = Probe::from_elements(vec![1, 2], operators);
    probe.shutdown();
    expect_abrupt_end(&mut probe);
    expect_no_cancellation(&mut probe);
  }
}

#[test]
fn a_chain_that_holds_elements_fails_the_subscriber_once() {
  let buffer = || -> Operator { Arc::new(BufferStage::<i32>::new(4, OverflowStrategy::Backpressure)) };
  let mut probe = Probe::from_elements((1..=10).collect(), vec![map(), buffer(), map(), buffer(), map()]);
  probe.request(1).expect_next(1);
  probe.shutdown();
  expect_abrupt_end(&mut probe);
}

#[test]
fn a_manual_upstream_is_cancelled_and_its_failure_reaches_the_subscriber_once() {
  for operators in [Vec::new(), vec![map(), map(), map()]] {
    let mut probe = manual(operators);
    probe.request(2).expect_request();
    probe.send_next(1).expect_next(1).expect_request();
    probe.shutdown();
    expect_abrupt_end(&mut probe);
    expect_cancelled_publisher(&mut probe);
  }
}

#[test]
fn a_manual_upstream_of_a_flow_is_cancelled() {
  let (mut probe, _) = Probe::manual_flow(&MapStage::new(|element: i32| element), &Attributes::none());
  probe.shutdown();
  expect_abrupt_end(&mut probe);
  expect_cancelled_publisher(&mut probe);
}

#[test]
fn a_recovering_operator_may_replace_the_failure_of_a_manual_upstream() {
  let mut probe = manual(vec![recover()]);
  probe.request(1).expect_request();
  probe.shutdown();
  probe.expect_next(FALLBACK).expect_complete().expect_no_message();
  expect_cancelled_publisher(&mut probe);
}

#[test]
fn a_fallback_that_nobody_has_asked_for_gives_way_to_the_shutdown() {
  let mut probe = manual(vec![recover()]);
  probe.shutdown();
  expect_abrupt_end(&mut probe);
  expect_cancelled_publisher(&mut probe);

  let mut probe = manual(vec![recover()]);
  probe.send_error(boom()).expect_no_message();
  probe.shutdown();
  expect_abrupt_end(&mut probe);
  expect_no_cancellation(&mut probe);
}

#[test]
fn a_stream_that_has_ended_gets_no_further_signal() {
  let mut completed = Probe::from_elements(vec![1], vec![map()]);
  completed.request(1).expect_next(1).expect_complete();
  completed.shutdown();
  completed.expect_no_message();
  expect_no_cancellation(&mut completed);

  let mut completed = manual(vec![map()]);
  completed.send_complete().expect_complete();
  completed.shutdown();
  completed.expect_no_message();
  expect_no_cancellation(&mut completed);

  let mut failed_by_its_publisher = manual(vec![map()]);
  failed_by_its_publisher.send_error(boom());
  let failed_by_its_source = Probe::scripted(vec![Err(boom())], vec![map()], &Attributes::none());
  for mut failed in [failed_by_its_publisher, failed_by_its_source] {
    assert_eq!(failed.expect_error().to_string(), boom().to_string());
    failed.shutdown();
    failed.expect_no_message();
    expect_no_cancellation(&mut failed);
  }
}

#[test]
fn a_subscriber_that_has_cancelled_gets_no_failure() {
  let mut inner = Probe::from_elements(vec![1, 2], vec![map()]);
  inner.request(1).expect_next(1).cancel(None);
  inner.shutdown();
  inner.expect_no_message();

  let mut probe = manual(vec![map()]);
  probe.cancel(Some(boom()));
  probe.shutdown();
  probe.expect_no_message();
  assert_eq!(probe.expect_cancellation().map(|cause| cause.to_string()), Some(boom().to_string()));
  probe.expect_no_upstream_message();
}

/// No failure runs through the stages here, so only the output boundary could fail the subscriber.
#[test]
fn a_delayed_cancellation_of_a_source_does_not_reopen_the_subscriber() {
  let strategy = CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::CompleteStage);
  for operators in [Vec::new(), vec![map()]] {
    let attributes = Attributes::cancellation_strategy(strategy);
    let mut probe = Probe::scripted(vec![Ok(1), Ok(2)], operators, &attributes);
    probe.request(1).expect_next(1).cancel(None);
    probe.shutdown();
    probe.expect_no_message();
  }
}

/// The operator delays the cancellation, so the publisher is still open at the shutdown, but the subscriber is not.
#[test]
fn a_delayed_cancellation_does_not_reopen_the_subscriber() {
  let strategy = CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::CompleteStage);
  let mut probe = Probe::manual(vec![map()], &Attributes::cancellation_strategy(strategy));
  probe.request(1).expect_request().cancel(Some(boom()));
  assert!(!probe.upstream_cancelled(), "the cancellation waits for its timer");
  probe.shutdown();
  probe.expect_no_message();
  expect_cancelled_publisher(&mut probe);
}

#[test]
fn a_second_shutdown_and_a_late_request_do_nothing() {
  for mut probe in [Probe::from_elements(vec![1, 2], vec![map()]), manual(vec![map()]), manual(vec![recover()])] {
    probe.shutdown();
    expect_abrupt_end(&mut probe);
    while probe.poll_upstream_signal().is_some() {}
    probe.shutdown();
    probe.request(1).cancel(None);
    probe.shutdown();
    probe.expect_no_message().expect_no_upstream_message();
  }
}

/// A sink stage is no output boundary. It fails through its input, or through its `postStop`.
#[test]
fn a_sink_stage_fails_with_the_reason_that_reaches_it() {
  let none = Attributes::none();
  let (mut probe, head) = Probe::manual_to_sink(vec![map()], &HeadSink::<i32>::new(), &none);
  probe.shutdown();
  let error = head.value().expect("completed").expect_err("failed");
  assert!(is_abrupt(&error), "{error:?}");
  expect_cancelled_publisher(&mut probe);

  let (mut probe, _, head) =
    Probe::from_source_stage_to_sink(&NeverSource, vec![map()], &HeadSink::<i32>::new(), &none);
  probe.shutdown();
  let error = head.value().expect("completed").expect_err("failed");
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error:?}");
  probe.expect_no_message().expect_no_upstream_message();
}
