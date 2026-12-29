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

//! Port of `stream-tests/.../impl/GraphStageLogicSpec.scala` (#1886).
//!
//! `emit` and `emitMultiple` of Pekko take a follow-up (`andThen`, `GraphStage.scala:1192,1241`), and
//! [`StageContext`] has none. The tests of `:193-205` and `:207-211` emit right away what Pekko emits in the
//! follow-up, so they check the order of the elements and the completion, and not the two cases.

extern crate fraktor_actor;

use std::{
  sync::{
    mpsc::{channel, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::{NoMoreElementsNeededError, StreamError},
  graph_ops::GraphFragment,
  interpreter::Connection,
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{graph::GraphInterpreterSpecKit, TestSink};

use super::{
  stage_blueprint::{await_seq, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const WAIT: Duration = Duration::from_secs(3);

/// `eagerTerminateInput`: the terminations of the default handler, and no elements.
struct EagerTerminateInput;

impl InHandler for EagerTerminateInput {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `eagerTerminateOutput`: the termination of the default handler, and no elements.
struct EagerTerminateOutput;

impl OutHandler for EagerTerminateOutput {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The handlers of `passThrough` (`GraphStageLogicSpec.scala:90-109`).
struct PassThrough;

impl InHandler for PassThrough {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: i32 = cx.grab(IN)?;
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete(OUT);
    Ok(())
  }
}

impl OutHandler for PassThrough {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

fn flow(build: impl Fn(&mut StageLogic) + Send + Sync + 'static) -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      build(&mut logic);
      Ok((logic, NotUsed))
    },
  )))
}

/// `GraphStageLogicSpec.scala:193-205` with `emit1234` (`:32-44`), without the follow-ups.
#[test]
fn emit_all_things_before_completing() {
  let emit1234 = flow(|logic| {
    logic.set_in_handler(0, Box::new(EagerTerminateInput));
    logic.set_out_handler(0, Box::new(EagerTerminateOutput));
    logic.set_pre_start(|cx| (1..=4).try_for_each(|n: i32| cx.emit(OUT, n)).map_err(StreamError::from_protocol));
  });
  let system = StreamSystem::start();
  let probe = Source::from_vec(Vec::new())
    .via(emit1234.named("testStage"))
    .run_with(&TestSink::probe(), &system)
    .expect("the stream runs");
  probe.request(5).expect_next_n_elements(1..=4).expect_complete();
}

/// `GraphStageLogicSpec.scala:207-211` with `emitEmptyIterable` (`:111-122`), without the follow-up.
#[test]
fn emit_properly_after_empty_iterable() {
  struct EmitEmptyIterable;
  impl OutHandler for EmitEmptyIterable {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.emit_multiple(OUT, Vec::<i32>::new()).map_err(StreamError::from_protocol)?;
      cx.emit(OUT, 42).map_err(StreamError::from_protocol)?;
      cx.complete_stage();
      Ok(())
    }
  }
  let source = Source::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (0, 1),
    |stage| Outlet::<i32>::new(stage, 0),
    |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_out_handler(0, Box::new(EmitEmptyIterable));
      Ok((logic, NotUsed))
    },
  )));
  assert_eq!(await_seq(&source, &StreamSystem::start()), [42]);
}

/// `GraphStageLogicSpec.scala:219-241`.
#[test]
fn invoke_lifecycle_hooks_in_the_right_order() {
  struct CompleteOnPull(Sender<&'static str>);
  impl OutHandler for CompleteOnPull {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.complete_stage();
      self.0.send("pulled").map_err(StreamError::from_error)
    }
  }
  let (test_actor, messages) = channel();
  let g = flow(move |logic| {
    let [pulled, pre_start, post_stop] = [(); 3].map(|()| test_actor.clone());
    logic.set_in_handler(0, Box::new(EagerTerminateInput));
    logic.set_out_handler(0, Box::new(CompleteOnPull(pulled)));
    logic.set_pre_start(move |_| pre_start.send("preStart").map_err(StreamError::from_error));
    logic.set_post_stop(move || post_stop.send("postStop").expect("the test listens"));
  });
  let system = StreamSystem::start();
  Source::single(1).via(g).run_with(&Sink::ignore(), &system).expect("the stream runs");

  for expected in ["preStart", "pulled", "postStop"] {
    assert_eq!(messages.recv_timeout(dilated(WAIT)), Ok(expected));
  }
}

/// `GraphStageLogicSpec.scala:243-299`. A stage is known by its number, and a released one is finalized.
#[test]
fn not_double_terminate_a_single_stage() {
  const UPSTREAM: usize = 0;
  const G: usize = 1;
  const PASS_THROUGH: usize = 2;
  const DOWNSTREAM: usize = 3;
  let (test_actor, messages) = channel();
  let mut g = StageLogic::new(vec![0], vec![1]);
  g.set_label("g");
  g.set_in_handler(0, Box::new(EagerTerminateInput));
  g.set_out_handler(0, Box::new(EagerTerminateOutput));
  g.set_post_stop(move || test_actor.send("postStop2").expect("the test listens"));
  let mut pass_through = StageLogic::new(vec![1], vec![2]);
  pass_through.set_label("passThrough");
  pass_through.set_in_handler(0, Box::new(PassThrough));
  pass_through.set_out_handler(0, Box::new(PassThrough));
  let events = Arc::new(Mutex::new(Vec::new()));
  let connect = |from, to| Connection::new(Some((from, 0)), Some((to, 0)));
  let mut kit = GraphInterpreterSpecKit::new(
    vec![
      GraphInterpreterSpecKit::upstream_probe("upstream", 0, events.clone()),
      g,
      pass_through,
      GraphInterpreterSpecKit::downstream_probe::<i32>("downstream", 2, events.clone()),
    ],
    vec![connect(UPSTREAM, G), connect(G, PASS_THROUGH), connect(PASS_THROUGH, DOWNSTREAM)],
    events,
  );
  let interpreter = kit.interpreter_mut();

  interpreter.with_stage_context(UPSTREAM, |cx| cx.complete(OUT)).expect("upstream runs");
  let no_more_elements_needed = Some(StreamError::from_error(NoMoreElementsNeededError));
  interpreter.with_stage_context(PASS_THROUGH, |cx| cx.cancel(IN, no_more_elements_needed)).expect("passThrough runs");
  interpreter.execute(1);

  assert_eq!(messages.try_recv(), Ok("postStop2"));
  assert!(interpreter.is_suspended());
  assert!(interpreter.stage(G).is_finalized());
  assert!(!interpreter.stage(PASS_THROUGH).is_finalized());
  assert_eq!(interpreter.active_stage(), None);

  assert_eq!(interpreter.connection(0).in_owner(), None);
  let partially_released = interpreter.connection(1);
  assert_eq!(partially_released.out_owner(), None);
  assert_eq!(partially_released.in_owner(), Some((PASS_THROUGH, 0)));

  let snapshot = interpreter.to_snapshot();
  let (in_label, out_label, _) = &snapshot.connections[1];
  assert_eq!((in_label, out_label), (&snapshot.stage_labels[PASS_THROUGH], &snapshot.stage_labels[G]));
  assert_eq!((in_label.as_str(), out_label.as_str()), ("passThrough", "<completed>"));

  interpreter.execute(1);
  assert!(messages.try_recv().is_err(), "postStop runs once");
  assert!(!interpreter.is_completed());
  assert!(!interpreter.is_suspended());
}

#[test]
fn detect_missing_in_and_out_handlers() {
  let s = StageLogic::new(vec![0], vec![1]);
  assert!(!s.has_in_handler(0));
  assert!(!s.has_out_handler(0));
}
