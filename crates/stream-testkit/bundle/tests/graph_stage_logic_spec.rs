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
//! A port of Pekko has the name that its stage gives it, such as `in`. Here its default name begins with the
//! type of the stage, so the inlet of a [`StageBlueprint`] is `StageBlueprint.in`.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{mpsc::channel, Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::{NoMoreElementsNeededError, StreamError},
  graph_ops::GraphFragment,
  interpreter::Connection,
  io::{IllegalArgumentError, IllegalStateError},
  operators::{basic_sources_sinks::MaybePromise, MapStage},
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  substream::source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{graph::GraphInterpreterSpecKit, TestSink};

use super::{
  stage_blueprint::{await_seq, await_some, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const WAIT: Duration = Duration::from_secs(3);
const NOT_YET_INITIALIZED: &str = "not yet initialized: only setHandler is allowed in GraphStageLogic constructor";

/// `new IllegalArgumentException("Don't argue like that!")` (`GraphStageLogicSpec.scala:175`).
#[derive(Debug)]
struct DoNotArgue;

impl fmt::Display for DoNotArgue {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Don't argue like that!")
  }
}

impl Error for DoNotArgue {}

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

/// The handlers of `passThrough` (`GraphStageLogicSpec.scala:88-109`).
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

/// An outlet that runs a function on each pull.
struct OnPull<F>(F);

impl<F: FnMut(&mut StageContext<'_>) -> Result<(), StreamError> + Send> OutHandler for OnPull<F> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.0)(cx)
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

fn source<Out: Send + 'static>(
  build: impl Fn(&mut StageLogic) -> Result<(), StreamError> + Send + Sync + 'static,
) -> Source<Out, NotUsed> {
  Source::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (0, 1),
    |stage| Outlet::<Out>::new(stage, 0),
    move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      build(&mut logic)?;
      Ok((logic, NotUsed))
    },
  )))
}

/// A flow with the eager handlers that starts with `pre_start`.
fn starting_with(
  pre_start: impl Fn(&mut StageContext<'_>) -> Result<(), StreamError> + Clone + Send + Sync + 'static,
) -> Flow<i32, i32, NotUsed> {
  flow(move |logic| {
    logic.set_in_handler(0, Box::new(EagerTerminateInput));
    logic.set_out_handler(0, Box::new(EagerTerminateOutput));
    logic.set_pre_start(pre_start.clone());
  })
}

/// `() => completeStage()`.
fn complete_stage() -> impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send {
  |cx| {
    cx.complete_stage();
    Ok(())
  }
}

/// `emit(out, 42, () => completeStage())` (`GraphStageLogicSpec.scala:118,132`).
fn emit_42_and_complete(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  cx.emit_and_then(OUT, 42, complete_stage())
}

/// `ReadNEmitN` (`GraphStageLogicSpec.scala:137-147`).
fn read_n_emit_n(n: usize) -> Flow<i32, i32, NotUsed> {
  starting_with(move |cx| {
    let emit =
      |cx: &mut StageContext<'_>, elements: Vec<i32>| cx.emit_multiple_and_then(OUT, elements, complete_stage());
    cx.read_n(IN, n, emit, |_, _| Ok(()))
  })
}

/// `ReadNEmitRestOnComplete` (`GraphStageLogicSpec.scala:149-161`).
fn read_n_emit_rest_on_complete(n: usize) -> Flow<i32, i32, NotUsed> {
  starting_with(move |cx| {
    let fail = |cx: &mut StageContext<'_>, _: Vec<i32>| {
      cx.fail_stage(StreamError::from_error(IllegalStateError::new("Shouldn't happen!")));
      Ok(())
    };
    cx.read_n(IN, n, fail, |cx, elements| cx.emit_multiple_and_then(OUT, elements, complete_stage()))
  })
}

/// `GraphStageLogicSpec.scala:166-168`.
#[test]
fn read_n_and_emit_n_before_completing() {
  let system = StreamSystem::start();
  let probe =
    Source::from_vec((1..=10).collect()).via(read_n_emit_n(2)).run_with(&TestSink::probe(), &system).expect("it runs");
  probe.request(10).expect_next_n_elements([1, 2]).expect_complete();
}

/// `GraphStageLogicSpec.scala:170-172`.
#[test]
fn read_n_should_not_emit_if_upstream_completes_before_n_is_sent() {
  let system = StreamSystem::start();
  let probe =
    Source::from_vec((1..=5).collect()).via(read_n_emit_n(6)).run_with(&TestSink::probe(), &system).expect("it runs");
  probe.request(10).expect_complete();
}

/// `GraphStageLogicSpec.scala:174-182`.
#[test]
fn read_n_should_not_emit_if_upstream_fails_before_n_is_sent() {
  let error = StreamError::from_error(DoNotArgue);
  let thrown = error.clone();
  let system = StreamSystem::start();
  let probe = Source::from_vec((1..=5).collect())
    .via_stage(MapStage::try_new(move |x: i32| if x > 3 { Err(thrown.clone()) } else { Ok(x) }))
    .via(read_n_emit_n(6))
    .run_with(&TestSink::probe(), &system)
    .expect("it runs");
  let received = probe.request(10).expect_error();
  assert!(received.same_instance(&error), "expected {error}, got {received}");
}

/// `GraphStageLogicSpec.scala:184-191`.
#[test]
fn read_n_should_provide_elements_read_if_on_complete_happens_before_n_elements_have_been_seen() {
  let system = StreamSystem::start();
  let probe = Source::from_vec((1..=5).collect())
    .via(read_n_emit_rest_on_complete(6))
    .run_with(&TestSink::probe(), &system)
    .expect("it runs");
  probe.request(10).expect_next_n_elements(1..=5).expect_complete();
}

/// `GraphStageLogicSpec.scala:193-205` with `emit1234` (`:32-44`).
#[test]
fn emit_all_things_before_completing() {
  let emit1234 = starting_with(|cx| {
    let emit = |cx: &mut StageContext<'_>, first: i32| {
      cx.emit_and_then(OUT, first, move |cx| cx.emit(OUT, first + 1).map_err(StreamError::from_protocol))
    };
    emit(cx, 1)?;
    emit(cx, 3)
  });
  let system = StreamSystem::start();
  let probe = Source::from_vec(Vec::new())
    .via(emit1234.named("testStage"))
    .run_with(&TestSink::probe(), &system)
    .expect("the stream runs");
  probe.request(5).expect_next(1);
  // Emitting with a callback leaves it open whether 2 or 3 is pushed first.
  let mut second_and_third = probe.expect_next_n(2);
  second_and_third.sort_unstable();
  assert_eq!(second_and_third, [2, 3]);
  probe.expect_next(4).expect_complete();
}

/// `GraphStageLogicSpec.scala:207-211` with `emitEmptyIterable` (`:111-122`).
#[test]
fn emit_properly_after_empty_iterable() {
  let emit_empty_iterable = source(|logic| {
    let on_pull = |cx: &mut StageContext<'_>| cx.emit_multiple_and_then(OUT, Vec::<i32>::new(), emit_42_and_complete);
    logic.set_out_handler(0, Box::new(OnPull(on_pull)));
    Ok(())
  });
  assert_eq!(await_seq::<i32, _>(&emit_empty_iterable, &StreamSystem::start()), [42]);
}

/// `GraphStageLogicSpec.scala:213-217` with `EmitSplitIterator` (`:124-135`).
#[test]
fn emit_properly_when_using_split_iterator() {
  let emit_split_iterator = source(|logic| {
    let on_pull = |cx: &mut StageContext<'_>| cx.emit_multiple_spliterator(OUT, [1, 2, 3], emit_42_and_complete);
    logic.set_out_handler(0, Box::new(OnPull(on_pull)));
    Ok(())
  });
  assert_eq!(await_seq::<i32, _>(&emit_split_iterator, &StreamSystem::start()), [1, 2, 3, 42]);
}

/// `GraphStageLogicSpec.scala:219-241`.
#[test]
fn invoke_lifecycle_hooks_in_the_right_order() {
  let (test_actor, messages) = channel();
  let g = flow(move |logic| {
    let [pulled, pre_start, post_stop] = [(); 3].map(|()| test_actor.clone());
    logic.set_in_handler(0, Box::new(EagerTerminateInput));
    let on_pull = move |cx: &mut StageContext<'_>| {
      cx.complete_stage();
      pulled.send("pulled").map_err(StreamError::from_error)
    };
    logic.set_out_handler(0, Box::new(OnPull(on_pull)));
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
  let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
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

  // A connection of Pekko refers to the handler at each end. Here that is the handler of the stage's port.
  assert_eq!(interpreter.connection(0).in_owner(), None);
  assert!(!interpreter.stage(G).has_in_handler(0), "upstreamConnection.inHandler should be(null)");
  let partially_released = interpreter.connection(1);
  assert_eq!(partially_released.out_owner(), None);
  assert!(!interpreter.stage(G).has_out_handler(0), "partiallyReleasedConnection.outHandler should be(null)");
  assert_eq!(partially_released.in_owner(), Some((PASS_THROUGH, 0)));
  assert!(
    interpreter.stage(PASS_THROUGH).has_in_handler(0),
    "partiallyReleasedConnection.inHandler should not be null"
  );

  let snapshot = interpreter.to_snapshot();
  let (in_label, out_label, _) = &snapshot.connections[1];
  assert_eq!((in_label, out_label), (&snapshot.stage_labels[PASS_THROUGH], &snapshot.stage_labels[G]));
  assert_eq!((in_label.as_str(), out_label.as_str()), ("passThrough", "<completed>"));

  interpreter.execute(1);
  assert!(messages.try_recv().is_err(), "postStop runs once");
  assert!(!interpreter.is_completed());
  assert!(!interpreter.is_suspended());
}

/// The message with which a stream that cannot start fails (`intercept[IllegalStateException]`).
fn illegal_state<Mat>(outcome: Result<Mat, StreamError>) -> String {
  let error = outcome.err().expect("the stream does not start");
  error.downcast_ref::<IllegalStateError>().expect("an IllegalStateError").to_string()
}

/// `GraphStageLogicSpec.scala:301-312`.
#[test]
fn not_allow_push_from_constructor() {
  let pushes = source(|logic| logic.push(OUT, 1));
  let message = illegal_state(pushes.run_with(&Sink::<i32, _>::ignore(), &StreamSystem::start()));
  assert!(message.starts_with(NOT_YET_INITIALIZED), "{message}");
}

/// `GraphStageLogicSpec.scala:314-325`.
#[test]
fn not_allow_pull_from_constructor() {
  let pulls = Sink::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 0),
    |stage| Inlet::<i32>::new(stage, 0),
    |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.pull(IN)?;
      Ok((logic, NotUsed))
    },
  )));
  let message = illegal_state(Source::single(1).run_with(&pulls, &StreamSystem::start()));
  assert!(message.starts_with(NOT_YET_INITIALIZED), "{message}");
}

fn maybe() -> Source<i32, MaybePromise<i32>> {
  Source::maybe()
}

/// A stage that sets no handler of its outlet: "ups we forgot the out handler".
fn without_out_handler() -> Flow<i32, i32, NotUsed> {
  flow(|logic| logic.set_in_handler(0, Box::new(EagerTerminateInput)))
}

fn assert_missing(message: &str, port: &str) {
  assert!(message.starts_with("No handler defined in stage ["), "{message}");
  assert!(message.contains(port), "{message}");
}

/// `GraphStageLogicSpec.scala:327-346`.
#[test]
fn give_a_good_error_message_if_in_handler_missing() {
  let outcome = maybe().via(flow(|_| {})).run_with(&Sink::ignore(), &StreamSystem::start());
  assert_missing(&illegal_state(outcome), "] for in port [StageBlueprint.in");
}

/// `GraphStageLogicSpec.scala:348-373`.
#[test]
fn give_a_good_error_message_if_out_handler_missing() {
  let outcome = maybe()
    .via(without_out_handler())
    // just to have another graphstage downstream
    .via_stage(MapStage::new(|_: i32| "whatever"))
    .run_with(&Sink::ignore(), &StreamSystem::start());
  assert_missing(&illegal_state(outcome), "] for out port [StageBlueprint.out");
}

/// `GraphStageLogicSpec.scala:375-398`.
#[test]
fn give_a_good_error_message_if_out_handler_missing_with_downstream_boundary() {
  let outcome = maybe().via(without_out_handler()).run_with(&Sink::ignore().async_boundary(), &StreamSystem::start());
  assert_missing(&illegal_state(outcome), "] for out port [StageBlueprint.out");
}

/// `GraphStageLogicSpec.scala:400-424`.
#[test]
fn give_a_good_error_message_if_handler_missing_with_downstream_publisher() {
  let outcome = maybe().async_boundary().via(without_out_handler()).run_with(&Sink::ignore(), &StreamSystem::start());
  assert_missing(&illegal_state(outcome), "] for out port [StageBlueprint.out");
}

/// `GraphStageLogicSpec.scala:426-450`.
#[test]
fn give_a_good_error_message_if_handler_missing_when_stage_is_an_island() {
  let outcome = maybe().via(without_out_handler()).async_boundary().run_with(&Sink::ignore(), &StreamSystem::start());
  assert_missing(&illegal_state(outcome), "] for out port [StageBlueprint.out");
}

/// `GraphStageLogicSpec.scala:452-457` with `SubstreamEmit` (`:46-68`).
#[test]
fn give_a_good_error_message_if_sub_source_is_pushed_twice() {
  struct IgnorePull;
  impl SubSourceOutletHandler<i32> for IgnorePull {
    fn on_pull(&mut self, _cx: &mut StageContext<'_>, _outlet: &SubSourceOutlet<i32>) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let substream_emit = source::<SubSource<i32>>(|logic| {
    let on_pull = |cx: &mut StageContext<'_>| {
      let sub_out = SubSourceOutlet::new(cx, "subOut", IgnorePull);
      sub_out.push(1)?;
      sub_out.push(2) // expecting this to fail!
    };
    logic.set_out_handler(0, Box::new(OnPull(on_pull)));
    Ok(())
  });
  let system = StreamSystem::start();
  let completion = substream_emit.async_boundary().run_with(&Sink::ignore(), &system).expect("the stream runs");
  let error = await_some("the failure of the stream", || completion.value()).expect_err("the second push fails");
  let cause = error.downcast_ref::<IllegalArgumentError>().expect("an IllegalArgumentError").to_string();
  assert!(cause.starts_with("Cannot push port (SubSourceOutlet(subOut)) twice, or before it being pulled"), "{cause}");
}
