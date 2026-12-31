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

//! What `SinkSpec.scala` leaves out about the composition of sinks: the stages of `Sink::foreach`, and fan-out
//! strategies whose branches take another element type than the combined sink.

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, NameAttribute},
  dsl::{Flow, Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::{junction::Broadcast, GraphFragment, GraphStage},
  materializer::{InterpreterSnapshot, MaterializerState},
  operators::{FlowStage, MapStage},
  shape::{Inlet, Outlet, UniformFanOutShape},
  stage::{CreateContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};

use super::{
  stage_blueprint::{await_result, await_some},
  stream_system::StreamSystem,
};

/// A strategy of the type `Int => Graph[UniformFanOutShape[Int, String], NotUsed]`.
fn labelling(outputs: usize) -> GraphFragment<UniformFanOutShape<i32, String>, NotUsed> {
  GraphFragment::new(move |builder| {
    let (flow, value) = Flow::from_function(|element: i32| format!("<{element}>")).graph().add_to(builder)?;
    builder.discard(value)?;
    let broadcast = builder.add(Broadcast::<String>::new(outputs, false).expect("broadcast"));
    builder.connect(flow.outlet(), broadcast.inlet())?;
    let shape = UniformFanOutShape::new(flow.inlet(), broadcast.outlets().to_vec());
    Ok((shape, builder.not_used()))
  })
}

/// A stage with one output that claims to keep the element type, although it changes it.
struct FalselyPreserving;

impl GraphStage for FalselyPreserving {
  type Mat = NotUsed;
  type Shape = UniformFanOutShape<i32, String>;

  fn is_type_preserving_fan_out(&self) -> bool {
    true
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    UniformFanOutShape::new(Inlet::new(stage, 0), vec![Outlet::new(stage, 0)])
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    outs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    MapStage::new(|element: i32| format!("<{element}>")).create_logic_and_materialized_value(ins[0], outs[0], cx)
  }
}

/// The labels of the logics that the only stream of `mat` runs.
fn running_logics(mat: &StreamSystem) -> Vec<String> {
  let mut answer = MaterializerState::stream_snapshots(mat).expect("a supervised materializer");
  let mut context = Context::from_waker(Waker::noop());
  let streams = await_some("the snapshot of the stream", || match Pin::new(&mut answer).poll(&mut context) {
    | Poll::Ready(streams) => Some(streams.expect("the stream answers")),
    | Poll::Pending => None,
  });
  assert_eq!(streams.len(), 1, "one stream runs");
  let [InterpreterSnapshot::Running { logics, .. }] = streams[0].active_interpreters() else {
    panic!("one interpreter runs: {streams:?}");
  };
  logics.iter().map(|logic| logic.label().to_owned()).collect()
}

/// `Flow[T].map(f).toMat(Sink.ignore)(Keep.right)` (`Sink.scala:343-344`) has two stages.
#[test]
fn foreach_runs_a_map_in_front_of_ignore() {
  let mat = StreamSystem::start();
  let done = Source::<i32, _>::maybe().run_with(&Sink::foreach(drop), &mat).expect("the stream runs");
  let logics = running_logics(&mat);
  assert_eq!(logics[logics.len() - 2..], ["map", "ignoreSink"], "{logics:?}");
  assert!(done.value().is_none(), "the source has not ended");
}

/// The materialized value is that of `Sink.ignore`, whose `postStop` names its own logic
/// (`GraphStages.scala:466-468`).
#[test]
fn foreach_reports_an_abrupt_termination_of_ignore() {
  let mat = StreamSystem::start();
  let done = Source::<i32, _>::maybe().run_with(&Sink::foreach(drop), &mat).expect("the stream runs");
  mat.shutdown();
  let error = await_some("foreach abrupt termination", || done.value()).expect_err("must fail");
  assert_eq!(error.downcast_ref(), Some(&AbruptStageTerminationError::new("ignoreSink")), "{error}");
}

/// The attributes of the composed sink reach its `map`, whose decider skips the element (`Ops.scala:72-82`).
#[test]
fn foreach_supervises_its_function_in_the_map() {
  let mat = StreamSystem::start();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let recorded = seen.clone();
  let sink = Sink::foreach(move |element: i32| {
    assert_ne!(element, 2, "the function rejects 2");
    recorded.lock().expect("seen").push(element);
  });
  let names: Vec<_> = sink.attributes().filtered::<NameAttribute>().into_iter().map(NameAttribute::name).collect();
  assert_eq!(names, ["foreachSink"]);

  let failed = Source::from_vec(vec![1, 2, 3]).run_with(&sink, &mat).expect("the stream runs");
  let error: StreamError = await_some("the failed stream", || failed.value()).expect_err("must fail");
  assert!(error.to_string().contains("the function rejects 2"), "{error}");
  assert_eq!(*seen.lock().expect("seen"), [1]);

  let resuming = sink.add_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let done = Source::from_vec(vec![1, 2, 3]).run_with(&resuming, &mat).expect("the stream runs");
  await_some("the end of the stream", || done.value()).expect("the stream succeeds");
  assert_eq!(*seen.lock().expect("seen"), [1, 1, 3]);
}

/// `Sink.combine[T, U, M](sinks)(strategy)` with `T != U` (`Sink.scala:395-425`).
#[test]
fn combine_takes_a_strategy_that_changes_the_element_type() {
  let mat = StreamSystem::start();
  let sink: Sink<i32, _> = Sink::combine(vec![Sink::<String, _>::seq(), Sink::seq()], labelling);
  let results = Source::from_vec(vec![1, 2]).run_with(&sink, &mat).expect("the stream runs");
  let collected: Vec<_> = results.iter().map(await_result).collect();
  assert_eq!(collected, [["<1>", "<2>"], ["<1>", "<2>"]]);
}

/// A single sink stays behind a strategy that changes the element type (`Sink.scala:408-416`).
#[test]
fn combine_routes_a_single_sink_through_a_strategy_that_changes_the_element_type() {
  let mat = StreamSystem::start();
  let source = Source::from_vec(vec![1, 2]);

  let routed: Sink<i32, _> = Sink::combine(vec![Sink::<String, _>::seq()], labelling);
  let results = source.run_with(&routed, &mat).expect("the stream runs");
  assert_eq!(results.iter().map(await_result).collect::<Vec<_>>(), [["<1>", "<2>"]]);

  let claimed: Sink<i32, _> = Sink::combine(vec![Sink::<String, _>::seq()], |_| {
    let strategy = GraphFragment::from_stage(FalselyPreserving);
    assert!(strategy.is_type_preserving_fan_out(), "the stage claims to keep the type");
    strategy
  });
  let results = source.run_with(&claimed, &mat).expect("the stream runs");
  assert_eq!(results.iter().map(await_result).collect::<Vec<_>>(), [["<1>", "<2>"]]);
}

/// `Sink.combine[T, U](first, second, rest)(strategy)` with `T != U` (`Sink.scala:358-373`).
#[test]
fn combine_many_takes_a_strategy_that_changes_the_element_type() {
  let mat = StreamSystem::start();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let recording = |branch: usize| {
    let recorded = seen.clone();
    Sink::foreach(move |element: String| recorded.lock().expect("seen").push((branch, element)))
  };
  let sink: Sink<i32, NotUsed> = Sink::combine_many(recording(0), recording(1), vec![recording(2)], labelling);
  Source::from_vec(vec![7]).run_with(&sink, &mat).expect("the stream runs");
  let mut elements = await_some("an element in each branch", || {
    let seen = seen.lock().expect("seen");
    (seen.len() == 3).then(|| seen.clone())
  });
  elements.sort();
  assert_eq!(elements, [0, 1, 2].map(|branch| (branch, "<7>".to_owned())));
}

/// `Sink.combineMat[T, U, M1, M2, M](first, second)(strategy)(matF)` with `T != U` (`Sink.scala:379-388`).
#[test]
fn combine_mat_takes_a_strategy_that_changes_the_element_type() {
  let mat = StreamSystem::start();
  let sink: Sink<i32, _> =
    Sink::combine_mat(Sink::<String, _>::seq(), Sink::<String, _>::last(), labelling, Keep::both);
  let (all, last) = Source::from_vec(vec![1, 2]).run_with(&sink, &mat).expect("the stream runs");
  assert_eq!(await_result(&all), ["<1>", "<2>"]);
  assert_eq!(await_result(&last), "<2>");
}
