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

//! Port of `stream-tests/.../impl/SubInletOutletSpec.scala` (Pekko v2.0.0).
//!
//! `GraphStageLogic` creates its `SubSinkInlet` and `SubSourceOutlet` in the constructor. Here both need
//! the running stage, so the stages create them in `pre_start`. The substreams run in the materializer of
//! the test, as the implicit materializer of the original does.

extern crate fraktor_actor;

use std::sync::{Arc, OnceLock};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::monitor::{WatchTerminationFlow, WatchTerminationFuture},
  graph_ops::{GraphFlow, GraphFragment},
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  substream::{
    sink::{SubSinkInlet, SubSinkInletHandler},
    source::{SubSourceOutlet, SubSourceOutletHandler},
  },
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use super::{
  from_materialization_spec::{await_some, sink_of},
  fusing_spec::source_of,
  restart_streams::Te,
  stage_blueprint::StageBlueprint,
  stream_system::StreamSystem,
  test_actor::{End, FutureDone, TellEnd},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// `subCompletion`: what the callback of the substream's future has stored.
#[derive(Clone, Default)]
struct SubCompletion {
  /// `None` in the cell if the future woke its callback before it had ended.
  end: Arc<OnceLock<Option<End>>>,
  callback: Arc<OnceLock<TellEnd>>,
}

impl SubCompletion {
  /// `future.onComplete(c => subCompletion = c)`. The future of a running substream is pending, so only its waker
  /// can store the end.
  fn store_end_of(&self, future: impl FutureDone) {
    let end = self.end.clone();
    let callback = TellEnd::new(future, move |value| {
      end.get_or_init(|| value);
    });
    callback.expect_pending();
    assert!(self.callback.set(callback).is_ok(), "the substream starts once");
  }
}

fn boom() -> StreamError {
  StreamError::from_error(Te("boom"))
}

fn watch_termination() -> Flow<&'static str, &'static str, WatchTerminationFuture> {
  Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()))
}

/// `awaitAssert(subCompletion should equal(..))`. A completion never changes once it is there.
fn await_completion(completion: &SubCompletion) -> End {
  await_some(|| completion.end.get().cloned()).expect("a callback that is woken by the end")
}

fn assert_success(completion: &SubCompletion) {
  if let Err(error) = await_completion(completion) {
    panic!("expected Success(Done), got Failure({error})");
  }
}

fn assert_boom(completion: &SubCompletion) {
  let error = await_completion(completion).expect_err("expected Failure(TE(boom))");
  assert_eq!(error.downcast_ref::<Te>(), Some(&Te("boom")), "{error}");
}

/// Forwards the elements of the side channel downstream (`subIn.setHandler`).
struct PassAlong;

impl SubSinkInletHandler<&'static str> for PassAlong {
  fn on_push(&mut self, cx: &mut StageContext<'_>, sub_in: &SubSinkInlet<&'static str>) -> Result<(), StreamError> {
    cx.push(OUT, sub_in.grab()?).map_err(StreamError::from_protocol)
  }
}

/// Runs the commands from upstream.
struct Commands;

impl InHandler for Commands {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match cx.grab::<&'static str>(IN)? {
      | "completeStage" => cx.complete_stage(),
      | "cancelStage" => cx.cancel_stage(None),
      | "failStage" => cx.fail_stage(boom()),
      | "closeAll" => {
        cx.cancel(IN, None);
        cx.complete(OUT);
      },
      | _ => {},
    }
    if cx.is_available_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

struct PullSubIn(Arc<OnceLock<SubSinkInlet<&'static str>>>);

impl OutHandler for PullSubIn {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    let sub_in = self.0.get().expect("a started stage");
    if sub_in.has_been_pulled() {
      return Ok(());
    }
    sub_in.pull()
  }
}

/// `PassAlongSubInStage` (`SubInletOutletSpec.scala:47-100`).
fn pass_along(
  mat: &StreamSystem,
  side_channel: Source<&'static str>,
  completion: &SubCompletion,
) -> Flow<&'static str, &'static str, NotUsed> {
  let (mat, completion) = ((**mat).clone(), completion.clone());
  let stage = StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      let slot = Arc::new(OnceLock::new());
      logic.set_in_handler(0, Box::new(Commands));
      logic.set_out_handler(0, Box::new(PullSubIn(slot.clone())));
      let (mat, completion, side_channel) = (mat.clone(), completion.clone(), side_channel.clone());
      logic.set_pre_start(move |cx| {
        let sub_in = SubSinkInlet::new(cx, "subin", PassAlong);
        assert!(slot.set(sub_in.clone()).is_ok(), "the stage starts once");
        let watched = side_channel.via_mat(watch_termination(), Keep::right).to(sink_of(sub_in.sink())).run(&mat)?;
        completion.store_end_of(watched);
        cx.pull(IN).map_err(StreamError::from_protocol)
      });
      Ok((logic, NotUsed))
    },
  );
  Flow::from_graph(GraphFragment::from_stage(stage))
}

/// `TestSetup` (`SubInletOutletSpec.scala:102-110`) and the lines that its four cases share.
fn completion_after(command: &'static str) -> (StreamSystem, SubCompletion) {
  let mat = StreamSystem::start();
  let (upstream, side_channel) = (TestPublisher::probe(), TestPublisher::probe());
  let (downstream, completion) = (TestSubscriber::probe(), SubCompletion::default());
  Source::from_publisher(upstream.clone())
    .via(pass_along(&mat, Source::from_publisher(side_channel.clone()), &completion))
    .run_with(&Sink::from_subscriber(downstream.clone()), &mat)
    .expect("the stream runs");
  downstream.request(1);
  side_channel.expect_request();
  upstream.expect_request();
  side_channel.send_next("a one");
  downstream.expect_next("a one");
  upstream.send_next(command);
  (mat, completion)
}

/// SubSinkInlet should: `SubInletOutletSpec.scala:112-120`.
#[test]
fn sub_sink_inlet_completes_automatically_when_parent_stage_completes() {
  let (mat, completion) = completion_after("completeStage");
  assert_success(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// SubSinkInlet should: `SubInletOutletSpec.scala:122-130`.
#[test]
fn sub_sink_inlet_completes_automatically_when_parent_stage_cancels() {
  let (mat, completion) = completion_after("cancelStage");
  assert_success(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// SubSinkInlet should: `SubInletOutletSpec.scala:132-140`.
#[test]
fn sub_sink_inlet_fails_automatically_when_parent_stage_fails() {
  let (mat, completion) = completion_after("failStage");
  assert_boom(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// SubSinkInlet should: `SubInletOutletSpec.scala:142-150`.
#[test]
fn sub_sink_inlet_completes_automatically_when_all_parent_ins_and_outs_are_closed() {
  let (mat, completion) = completion_after("closeAll");
  assert_success(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// Pulls the parent stage when the substream wants an element (`subOut.setHandler`).
struct PullParent;

impl SubSourceOutletHandler<&'static str> for PullParent {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, _: &SubSourceOutlet<&'static str>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

/// Runs the commands, and gives every other element to the substream.
struct CommandsOrElements(Arc<OnceLock<SubSourceOutlet<&'static str>>>);

impl InHandler for CommandsOrElements {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match cx.grab::<&'static str>(IN)? {
      | "completeStage" => cx.complete_stage(),
      | "cancelStage" => cx.cancel_stage(None),
      | "failStage" => cx.fail_stage(boom()),
      | "completeAll" => cx.cancel(IN, None),
      | other => self.0.get().expect("a started stage").push(other)?,
    }
    Ok(())
  }
}

/// `ContrivedSubSourceStage` (`SubInletOutletSpec.scala:158-192`).
fn contrived_sub_source(mat: &StreamSystem, completion: &SubCompletion) -> Sink<&'static str, NotUsed> {
  let (mat, completion) = ((**mat).clone(), completion.clone());
  let stage = StageBlueprint::new(
    (1, 0),
    |stage| Inlet::new(stage, 0),
    move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      let slot = Arc::new(OnceLock::new());
      logic.set_in_handler(0, Box::new(CommandsOrElements(slot.clone())));
      let (mat, completion) = (mat.clone(), completion.clone());
      logic.set_pre_start(move |cx| {
        let sub_out = SubSourceOutlet::new(cx, "subout", PullParent);
        assert!(slot.set(sub_out.clone()).is_ok(), "the stage starts once");
        let ignored = source_of::<&'static str, _>(sub_out.source()).run_with(&Sink::ignore(), &mat)?;
        completion.store_end_of(ignored);
        Ok(())
      });
      Ok((logic, NotUsed))
    },
  );
  Sink::from_graph(GraphFragment::from_stage(stage))
}

/// `Source("element" :: command :: Nil).runWith(Sink.fromGraph(stage))`.
fn sub_source_completion_after(command: &'static str) -> (StreamSystem, SubCompletion) {
  let (mat, completion) = (StreamSystem::start(), SubCompletion::default());
  let elements = Source::from_vec(vec!["element", command]);
  elements.run_with(&contrived_sub_source(&mat, &completion), &mat).expect("the stream runs");
  (mat, completion)
}

/// SubSourceOutlet should: `SubInletOutletSpec.scala:194-198`.
#[test]
fn sub_source_outlet_completes_automatically_when_parent_stage_completes() {
  let (mat, completion) = sub_source_completion_after("completeStage");
  assert_success(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// SubSourceOutlet should: `SubInletOutletSpec.scala:199-203`.
#[test]
fn sub_source_outlet_completes_automatically_when_parent_stage_cancels() {
  let (mat, completion) = sub_source_completion_after("cancelStage");
  assert_success(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// SubSourceOutlet should: `SubInletOutletSpec.scala:204-208`.
#[test]
fn sub_source_outlet_fails_automatically_when_parent_stage_fails() {
  let (mat, completion) = sub_source_completion_after("failStage");
  assert_boom(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// SubSourceOutlet should: `SubInletOutletSpec.scala:209-213`.
#[test]
fn sub_source_outlet_cancels_automatically_when_all_parent_ins_and_outs_are_closed() {
  let (mat, completion) = sub_source_completion_after("completeAll");
  assert_success(&completion);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}
