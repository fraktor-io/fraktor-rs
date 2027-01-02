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

//! A connection that holds an element and a closing event delivers the element first, and only then puts the
//! closing event in the queue, behind what the stage sent (`GraphInterpreter.scala:688-692`, #4198).
//!
//! Every test runs the interpreter event by event, because a chased push hides the order of the queue.

extern crate fraktor_actor;

use std::{
  panic::panic_any,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFlow},
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit, GraphSinkProbe, GraphVecSource, InterpreterTestEvent,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const ALL_EVENTS: usize = 1_000;
const SOURCE: usize = 0;
const RELAY: usize = 1;
const SINK: usize = 2;

fn on_next(element: i32) -> Vec<InterpreterTestEvent> {
  vec![InterpreterTestEvent::OnNext("downstream".into(), element.to_string())]
}

fn on_complete() -> Vec<InterpreterTestEvent> {
  vec![InterpreterTestEvent::OnComplete("downstream".into())]
}

fn on_error(error: &StreamError) -> Vec<InterpreterTestEvent> {
  vec![InterpreterTestEvent::OnError("downstream".into(), error.clone())]
}

const fn nothing() -> Vec<InterpreterTestEvent> {
  Vec::new()
}

/// Runs the queue event by event until it is empty, and returns what the sink saw during each event.
fn single_steps(kit: &mut GraphInterpreterSpecKit) -> Vec<Vec<InterpreterTestEvent>> {
  let mut steps = Vec::new();
  while kit.interpreter().is_suspended() {
    assert_eq!(kit.step(), 1, "a queued connection is one event");
    steps.push(kit.last_events().iter().cloned().collect());
  }
  steps
}

/// What the relay does with the element.
enum Answer {
  PassesOn,
  PassesOnAndCompletes,
  ReturnsAnError(StreamError),
  Panics(StreamError),
}

struct Relay(Answer);

impl InHandler for Relay {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(IN)?;
    match &self.0 {
      | Answer::PassesOn => cx.push(OUT, element).map_err(StreamError::from_protocol),
      | Answer::PassesOnAndCompletes => {
        cx.push(OUT, element).map_err(StreamError::from_protocol)?;
        cx.complete_stage();
        Ok(())
      },
      | Answer::ReturnsAnError(error) => Err(error.clone()),
      | Answer::Panics(error) => panic_any(error.clone()),
    }
  }
}

struct PullOnDemand;

impl OutHandler for PullOnDemand {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

struct ReadOnDemand;

impl OutHandler for ReadOnDemand {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.read_n::<i32>(IN, 1, |cx, elements| cx.push(OUT, elements[0]).map_err(StreamError::from_protocol), |_, _| Ok(()))
  }
}

/// The tests fire the timer themselves, so nothing waits for the delay.
fn complete_after_a_delay() -> Attributes {
  let strategy = CancellationStrategy::after_delay(Duration::from_millis(500), CancellationStrategy::CompleteStage);
  Attributes::cancellation_strategy(strategy)
}

fn relay(answer: Answer, out_handler: impl OutHandler + 'static) -> StageLogic {
  let mut logic = StageLogic::new(vec![0], vec![1]);
  logic.set_in_handler(0, Box::new(Relay(answer)));
  logic.set_out_handler(0, Box::new(out_handler));
  logic
}

/// `source ~> relay ~> sink`, where the sink waits for an element and the source has not answered yet.
fn asked(relay: StageLogic) -> GraphInterpreterSpecKit {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![relay]);
  kit.request_downstream(SINK, ALL_EVENTS);
  assert_eq!(*kit.last_events(), [InterpreterTestEvent::RequestOne("upstream".into())]);
  kit
}

/// The source pushes its last element and ends in the same turn, so that the connection holds both.
fn give_the_last(kit: &mut GraphInterpreterSpecKit, failure: Option<StreamError>) {
  let pushed = kit.interpreter_mut().with_stage_context(SOURCE, |cx| {
    let pushed = cx.push(OUT, 1);
    match failure {
      | Some(error) => cx.fail(OUT, error),
      | None => cx.complete(OUT),
    }
    pushed
  });
  pushed.expect("the source runs").expect("the element was requested");
}

#[test]
fn the_second_element_arrives_within_seven_events() {
  let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut builder = GraphDsl::new();
  let source = builder.add(GraphVecSource::new([1, 2]));
  let sink = builder.add(GraphSinkProbe::<i32>::new("downstream", events.clone()));
  let (first, _) = GraphFlow::from_fn(|element: i32| element).add_to(&mut builder).expect("the first map");
  let (second, _) = GraphFlow::from_fn(|element: i32| element).add_to(&mut builder).expect("the second map");
  builder.connect(source, first.inlet()).expect("source ~> map");
  builder.connect(first.outlet(), second.inlet()).expect("map ~> map");
  builder.connect(second.outlet(), sink).expect("map ~> sink");
  let graph = builder.build_closed().expect("a closed graph");
  let (interpreter, _) = graph.materialize(&MaterializationEnv::empty()).expect("one island");
  let mut kit = GraphInterpreterSpecKit::from_uninitialized_interpreter(interpreter, events).with_chase_limit(0);
  kit.init();
  kit.request_downstream(sink.stage(), ALL_EVENTS);
  assert_eq!(*kit.last_events(), on_next(1));

  kit.request_downstream(sink.stage(), 0);
  let steps = single_steps(&mut kit);

  // Three pulls, two pushes, the end of the source at the first map, and the push to the sink.
  assert_eq!(steps[..7], [nothing(), nothing(), nothing(), nothing(), nothing(), nothing(), on_next(2)]);
  assert_eq!(steps[7..], [nothing(), on_complete()], "the end passes the second map and reaches the sink");
}

#[test]
fn the_completion_comes_behind_the_push_of_the_handler() {
  let mut kit = asked(relay(Answer::PassesOn, PullOnDemand));
  give_the_last(&mut kit, None);
  assert_eq!(single_steps(&mut kit), [nothing(), on_next(1), nothing(), on_complete()]);
}

#[test]
fn the_failure_comes_behind_the_push_of_the_handler() {
  let mut kit = asked(relay(Answer::PassesOn, PullOnDemand));
  let error = StreamError::from_message("the source broke");
  give_the_last(&mut kit, Some(error.clone()));
  assert_eq!(single_steps(&mut kit), [nothing(), on_next(1), nothing(), on_error(&error)]);
}

#[test]
fn the_completion_comes_behind_the_push_of_a_read() {
  let mut kit = asked(relay(Answer::PassesOn, ReadOnDemand));
  give_the_last(&mut kit, None);
  assert_eq!(single_steps(&mut kit), [nothing(), on_next(1), nothing(), on_complete()]);
}

#[test]
fn a_panicking_push_hook_keeps_the_completion_behind_the_push() {
  let mut kit = asked(relay(Answer::PassesOn, PullOnDemand));
  let calls = Arc::new(AtomicUsize::new(0));
  let counted = calls.clone();
  kit.interpreter_mut().set_push_instrumentation_hook(move |_| {
    counted.fetch_add(1, Ordering::SeqCst);
    panic!("the hook panics");
  });
  give_the_last(&mut kit, None);
  assert_eq!(single_steps(&mut kit), [nothing(), on_next(1), nothing(), on_complete()]);
  assert_eq!(calls.load(Ordering::SeqCst), 2, "one call for each push");
}

/// `EagerTerminateInput` ignores the push, and the completion still ends the stage (`GraphStage.scala:142-145`).
#[test]
fn the_completion_is_not_lost_behind_an_ignored_push() {
  let mut logic = relay(Answer::PassesOn, PullOnDemand);
  logic.set_attributes(&complete_after_a_delay());
  let mut kit = asked(logic);
  kit.interpreter_mut().with_stage_context(RELAY, |cx| cx.cancel(IN, None)).expect("the relay runs");
  give_the_last(&mut kit, None);
  assert_eq!(single_steps(&mut kit), [nothing(), nothing(), on_complete()]);
}

/// The closed inlet still gets its event, as `enqueue` does not look at the state (`GraphInterpreter.scala:691`).
#[test]
fn a_stage_that_completes_itself_comes_before_the_completion_of_its_source() {
  let mut kit = asked(relay(Answer::PassesOnAndCompletes, PullOnDemand));
  give_the_last(&mut kit, None);
  assert_eq!(single_steps(&mut kit), [nothing(), on_next(1), nothing(), on_complete()]);
  assert!(kit.interpreter().is_completed());
}

/// An exception of `onPush` passes the `enqueue`, and `reportStageError` closes the inlet
/// (`GraphInterpreter.scala:509-512,690-691`).
#[test]
fn a_failed_push_leaves_no_event_of_its_connection() {
  let error = StreamError::from_message("the relay fails");
  for answer in [Answer::ReturnsAnError(error.clone()), Answer::Panics(error.clone())] {
    let mut kit = asked(relay(answer, PullOnDemand));
    give_the_last(&mut kit, None);
    assert_eq!(single_steps(&mut kit), [nothing(), on_error(&error)]);
    assert!(kit.interpreter().is_completed());
  }
}

/// The failure of the stage cancels the inlet only after the delay (`GraphStage.scala:773-789`). The completion that the
/// exception skipped does not end the stage earlier.
#[test]
fn a_failed_push_waits_for_the_delay_of_its_cancellation() {
  let error = StreamError::from_message("the relay fails");
  let mut logic = relay(Answer::ReturnsAnError(error.clone()), PullOnDemand);
  logic.set_attributes(&complete_after_a_delay());
  let mut kit = asked(logic);
  give_the_last(&mut kit, None);
  assert_eq!(single_steps(&mut kit), [nothing(), on_error(&error)]);
  assert!(!kit.interpreter().is_completed(), "the inlet of the relay is open");
  assert_eq!(kit.interpreter().pending_cancellation_timers(), [(RELAY, IN)]);

  kit.interpreter_mut().fire_cancellation_timer(RELAY, IN);

  assert!(kit.interpreter().is_completed());
}

/// `Map` calls `failStage` itself when its function throws (`Ops.scala:76-78`), so `onPush` returns and the `enqueue`
/// behind it runs.
#[test]
fn a_supervised_stop_comes_before_the_completion_of_its_source() {
  let error = StreamError::from_message("the function fails");
  let thrown = error.clone();
  let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut builder = GraphDsl::new();
  let source = builder.add(GraphVecSource::new([1]));
  let sink = builder.add(GraphSinkProbe::<i32>::new("downstream", events.clone()));
  let map = GraphFlow::from_fn(move |_: i32| -> i32 { panic_any(thrown.clone()) });
  let (map, _) = map.add_to(&mut builder).expect("the map");
  builder.connect(source, map.inlet()).expect("source ~> map");
  builder.connect(map.outlet(), sink).expect("map ~> sink");
  let graph = builder.build_closed().expect("a closed graph");
  let (interpreter, _) = graph.materialize(&MaterializationEnv::empty()).expect("one island");
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, events);
  kit.request_downstream(sink.stage(), 0);

  let steps = single_steps(&mut kit);

  assert_eq!(steps, [nothing(), nothing(), nothing(), on_error(&error), nothing()], "two pulls and a push first");
  assert!(kit.interpreter().is_completed());
}
