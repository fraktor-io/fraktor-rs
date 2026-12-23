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

//! Port of `stream-tests/.../scaladsl/CancellationStrategySpec.scala` (#1889).
//!
//! The three "cancellation races with BidiStacks" cases need `SharedKillSwitch` and stay GAP-SCL-001
//! (#1896). `AfterDelay` runs on virtual time: the test fires the elapsed timers explicitly where the
//! original waits 500 ms.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::Connection,
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

#[derive(Debug)]
struct TestException(&'static str);

impl fmt::Display for TestException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestException {}

const LIMIT: usize = 1_000;
const IN: usize = 0;
const OUT1: usize = 2;
const OUT2: usize = 3;
const NO_MORE: &str = "No more elements needed";

struct FanOutIn;

impl InHandler for FanOutIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
    cx.push(OutletId::new(1), element).map_err(StreamError::from_protocol)
  }
}

struct FanOutOut {
  waiting_for_pulls: Arc<AtomicUsize>,
}

impl OutHandler for FanOutOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.waiting_for_pulls.fetch_sub(1, Ordering::SeqCst) == 1 {
      self.waiting_for_pulls.store(2, Ordering::SeqCst);
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

/// `TestSetup`: `inProbe ~> TestFanOut ~> (out1Probe, out2Probe)` with the graph-level strategy.
fn setup(strategy: CancellationStrategy) -> GraphInterpreterSpecKit {
  let events = Arc::new(Mutex::new(Vec::new()));
  let waiting = Arc::new(AtomicUsize::new(2));
  let mut upstream = GraphInterpreterSpecKit::upstream_probe("in", 0, events.clone());
  let mut fan_out = StageLogic::new(vec![0], vec![1, 2]);
  fan_out.set_label("fanOut");
  fan_out.set_in_handler(0, Box::new(FanOutIn));
  fan_out.set_out_handler(0, Box::new(FanOutOut { waiting_for_pulls: waiting.clone() }));
  fan_out.set_out_handler(1, Box::new(FanOutOut { waiting_for_pulls: waiting }));
  let mut out1 = GraphInterpreterSpecKit::downstream_probe::<i32>("out1", 1, events.clone());
  let mut out2 = GraphInterpreterSpecKit::downstream_probe::<i32>("out2", 2, events.clone());
  for stage in [&mut upstream, &mut fan_out, &mut out1, &mut out2] {
    stage.set_attributes(&Attributes::cancellation_strategy(strategy));
  }
  let connections = vec![
    Connection::new(Some((0, 0)), Some((1, 0))),
    Connection::new(Some((1, 0)), Some((2, 0))),
    Connection::new(Some((1, 1)), Some((3, 0))),
  ];
  let mut kit = GraphInterpreterSpecKit::new(vec![upstream, fan_out, out1, out2], connections, events);
  // Some basic testing that data flows.
  kit.request_downstream(OUT1, LIMIT);
  kit.request_downstream(OUT2, LIMIT);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("in"))]);
  kit.push_upstream(IN, 42, LIMIT);
  assert_eq!(
    kit.last_events(),
    vec![
      InterpreterTestEvent::OnNext(String::from("out1"), String::from("42")),
      InterpreterTestEvent::OnNext(String::from("out2"), String::from("42")),
    ]
  );
  kit
}

fn cancel_out1(kit: &mut GraphInterpreterSpecKit, cause: Option<StreamError>) {
  kit.cancel_downstream(OUT1, cause, LIMIT);
}

/// Fires every elapsed `AfterDelay` timer until none is left (virtual time passes the delay).
fn elapse_delays(kit: &mut GraphInterpreterSpecKit) {
  loop {
    let pending = kit.interpreter().pending_cancellation_timers();
    if pending.is_empty() {
      break;
    }
    for (stage, inlet) in pending {
      kit.interpreter_mut().fire_cancellation_timer(stage, inlet);
    }
    kit.step_all();
  }
}

fn cancel(cause: Option<&str>) -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel(String::from("in"), cause.map(String::from))
}

fn out2_complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(String::from("out2"))
}

fn out2_error(message: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::OnError(String::from("out2"), String::from(message))
}

fn te() -> StreamError {
  StreamError::from_error(TestException("This is a TestException"))
}

#[test]
fn complete_stage_completes_if_no_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::CompleteStage);
  cancel_out1(&mut kit, None);
  assert_eq!(kit.last_events(), vec![cancel(None), out2_complete()]);
}

#[test]
fn complete_stage_completes_and_propagates_cause_if_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::CompleteStage);
  cancel_out1(&mut kit, Some(te()));
  assert_eq!(kit.last_events(), vec![cancel(Some("This is a TestException")), out2_complete()]);
}

#[test]
fn fail_stage_fails_if_no_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::FailStage);
  cancel_out1(&mut kit, None);
  assert_eq!(kit.last_events(), vec![cancel(Some(NO_MORE)), out2_error(NO_MORE)]);
}

#[test]
fn fail_stage_fails_if_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::FailStage);
  cancel_out1(&mut kit, Some(te()));
  assert_eq!(kit.last_events(), vec![cancel(Some("This is a TestException")), out2_error("This is a TestException")]);
}

#[test]
fn propagate_failure_completes_if_no_failure() {
  let mut kit = setup(CancellationStrategy::PropagateFailure);
  cancel_out1(&mut kit, None);
  assert_eq!(kit.last_events(), vec![cancel(None), out2_complete()]);
}

#[test]
fn propagate_failure_propagates_failure() {
  let mut kit = setup(CancellationStrategy::PropagateFailure);
  cancel_out1(&mut kit, Some(te()));
  assert_eq!(kit.last_events(), vec![cancel(Some("This is a TestException")), out2_error("This is a TestException")]);
}

fn after_delay_fail_stage() -> CancellationStrategy {
  CancellationStrategy::after_delay(Duration::from_millis(500), CancellationStrategy::FailStage)
}

#[test]
fn after_delay_applies_given_strategy_after_delay() {
  let mut kit = setup(after_delay_fail_stage());
  cancel_out1(&mut kit, None);
  assert!(kit.last_events().is_empty(), "nothing propagates before the delay elapses");
  elapse_delays(&mut kit);
  let events = kit.last_events();
  assert!(events.contains(&cancel(Some(NO_MORE))), "{events:?}");
  assert!(events.contains(&out2_error(NO_MORE)), "{events:?}");
}

#[test]
fn after_delay_prevents_further_elements_from_coming_through() {
  let mut kit = setup(after_delay_fail_stage());
  kit.request_downstream(OUT1, LIMIT);
  kit.request_downstream(OUT2, LIMIT);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("in"))]);
  cancel_out1(&mut kit, None);
  kit.push_upstream(IN, 123, LIMIT);
  // Cancellation has not propagated yet, so the element still reaches out2 but not out1.
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("out2"), String::from("123"))]);
  elapse_delays(&mut kit);
  let events = kit.last_events();
  assert!(events.contains(&cancel(Some(NO_MORE))), "{events:?}");
  assert!(events.contains(&out2_error(NO_MORE)), "{events:?}");
}

/// Asks for one element and counts the pushes that reach it.
struct CountPushes(Arc<AtomicUsize>);

impl InHandler for CountPushes {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A sink that cancelled its inlet under `AfterDelay` before the requested element arrived. The
/// element is a clone of `element`, so its count tells whether the stream still holds it.
fn element_arrives_during_the_delay(element: &Arc<i32>) -> (GraphInterpreterSpecKit, Arc<AtomicUsize>) {
  let events = Arc::new(Mutex::new(Vec::new()));
  let pushes = Arc::new(AtomicUsize::new(0));
  let upstream = GraphInterpreterSpecKit::upstream_probe("in", 0, events.clone());
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(CountPushes(pushes.clone())));
  sink.set_attributes(&Attributes::cancellation_strategy(after_delay_fail_stage()));
  sink.set_pre_start(|cx| {
    cx.set_keep_going(true);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  });
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0)))];
  let mut kit = GraphInterpreterSpecKit::new(vec![upstream, sink], connections, events);
  kit.step_all();
  kit.last_events();
  kit.interpreter_mut().with_stage_context(SINK, |cx| cx.cancel(InletId::new(0), None)).unwrap();
  kit.push_upstream(IN, element.clone(), LIMIT);
  (kit, pushes)
}

const SINK: usize = 1;

fn sink_has_element(kit: &mut GraphInterpreterSpecKit) -> bool {
  kit.interpreter_mut().with_stage_context(SINK, |cx| cx.is_available_in(InletId::new(0))).unwrap()
}

/// `EagerTerminateInput` ignores the push and leaves the element in the slot
/// (`GraphStage.scala:142-145,775-788`). No upstream case looks at the inlet during the delay; the
/// published `pekko-stream` artifact shows the same values.
#[test]
fn after_delay_keeps_an_element_that_arrives_during_the_delay() {
  let element = Arc::new(7);
  let (mut kit, pushes) = element_arrives_during_the_delay(&element);
  assert_eq!(pushes.load(Ordering::SeqCst), 0, "the stage does not see the push");
  assert!(sink_has_element(&mut kit));
  let grabbed = kit.interpreter_mut().with_stage_context(SINK, |cx| cx.grab::<Arc<i32>>(InletId::new(0))).unwrap();
  assert_eq!(grabbed.unwrap(), element);
  assert!(!sink_has_element(&mut kit));
}

/// The timer cancels as usual, which discards the element of an open upstream
/// (`GraphInterpreter.scala:920-935`).
#[test]
fn after_delay_discards_the_element_when_the_timer_fires() {
  let element = Arc::new(7);
  let (mut kit, _) = element_arrives_during_the_delay(&element);
  assert_eq!(Arc::strong_count(&element), 2, "the inlet holds the element");
  elapse_delays(&mut kit);
  assert_eq!(kit.last_events(), vec![cancel(None)]);
  assert!(!sink_has_element(&mut kit));
  assert_eq!(Arc::strong_count(&element), 1);
}

/// `EagerTerminateInput` ends the stage with its upstream. The element stays on the connection until
/// the interpreter finishes (`GraphInterpreter.scala:398-409`).
#[test]
fn after_delay_releases_the_element_when_the_upstream_ends_during_the_delay() {
  let element = Arc::new(7);
  let (mut kit, _) = element_arrives_during_the_delay(&element);
  assert_eq!(Arc::strong_count(&element), 2, "the inlet holds the element");
  kit.interpreter_mut().with_stage_context(IN, |cx| cx.complete(OutletId::new(0))).unwrap();
  kit.step_all();
  assert!(kit.interpreter().is_completed(), "the end of the upstream ended the sink");
  assert!(kit.interpreter().pending_cancellation_timers().is_empty());
  kit.interpreter_mut().finish();
  assert_eq!(Arc::strong_count(&element), 1);
}
