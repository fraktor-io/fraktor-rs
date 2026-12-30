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

//! Stages that a spec defines in place, as `new GraphStageWithMaterializedValue { ... }` does.

use std::{
  marker::PhantomData,
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  async_time::timers::InitialDelayStage,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{junction::Concat, GraphFlow, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::{HeadSink, SinkValue},
    FlowStage, SinkStage, TypedFlowStage,
  },
  shape::{FlowShape, Inlet},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::GraphSeqSink;

use super::stream_test_kit_spec::dilated;

const WAIT: Duration = Duration::from_secs(3);

type CreateFn<M> =
  Box<dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError> + Send + Sync>;

/// A stage made of its ports, its shape and the function that creates its logic.
pub(crate) struct StageBlueprint<S, M> {
  ports: (usize, usize),
  shape: fn(usize) -> S,
  initial_attributes: Attributes,
  create: CreateFn<M>,
}

impl<S: 'static, M: Send + 'static> StageBlueprint<S, M> {
  /// A stage with `ports` inlets and outlets.
  pub(crate) fn new(
    ports: (usize, usize),
    shape: fn(usize) -> S,
    create: impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError>
      + Send
      + Sync
      + 'static,
  ) -> Self {
    Self { ports, shape, initial_attributes: Attributes::none(), create: Box::new(create) }
  }

  /// `override def initialAttributes`.
  pub(crate) fn with_initial_attributes(mut self, attributes: Attributes) -> Self {
    self.initial_attributes = attributes;
    self
  }
}

impl<S: 'static, M: Send + 'static> GraphStage for StageBlueprint<S, M> {
  type Mat = M;
  type Shape = S;

  fn initial_attributes(&self) -> Attributes {
    self.initial_attributes.clone()
  }

  fn inlet_count(&self) -> usize {
    self.ports.0
  }

  fn outlet_count(&self) -> usize {
    self.ports.1
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, M), StreamError> {
    (self.create)(in_connections, out_connections, cx)
  }
}

/// `Sink.head`.
pub(crate) fn head<T: Send + 'static>() -> Sink<T, SinkValue<T>> {
  let stage = StageBlueprint::new(
    (1, 0),
    |stage| Inlet::new(stage, 0),
    |ins, _, cx| HeadSink::<T>::new().create_logic_and_materialized_value(ins[0], cx),
  );
  Sink::from_graph(GraphFragment::from_stage(stage))
}

/// `Flow[T].concat(source)`, which drops the materialized value of `source`.
pub(crate) fn concat<T: Send + 'static, Mat: Send + 'static>(source: Source<T, Mat>) -> Flow<T, T, NotUsed> {
  Flow::from_graph(GraphFlow::new(move |builder| {
    let (second, value) = source.graph().add_to(builder)?;
    builder.discard(value)?;
    let concat = builder.add_with_detached_inputs::<T, T, Concat<T>>(Concat::new(2).expect("two inlets"))?;
    builder.connect(second, concat.inlets()[1])?;
    let unused = builder.not_used();
    Ok((FlowShape::new(concat.inlets()[0], concat.outlet()), unused))
  }))
}

/// `initialDelay(delay)`, with the timers of the running stream.
pub(crate) struct InitialDelay<T>(Duration, PhantomData<fn() -> T>);

impl<T> InitialDelay<T> {
  pub(crate) const fn new(delay: Duration) -> Self {
    Self(delay, PhantomData)
  }
}

impl<T: Send + 'static> FlowStage for InitialDelay<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (registry, id) = cx.env().timers().zip(cx.stage_id()).expect("the timers of a running stream");
    let mut logic = InitialDelayStage::new(self.0).build_stage_logic(id, in_conn, out_conn, registry);
    logic.set_attributes(cx.inherited());
    Ok((logic, NotUsed))
  }
}

impl<T: Send + 'static> TypedFlowStage for InitialDelay<T> {
  type In = T;
  type Out = T;
}

/// `Await.result(future, 3.seconds)`.
pub(crate) fn await_result<T: Clone>(value: &SinkValue<T>) -> T {
  await_some("the materialized value", || value.value()).expect("the stream succeeds")
}

/// Polls `probe` until it returns a value.
pub(crate) fn await_some<T>(what: &str, probe: impl FnMut() -> Option<T>) -> T {
  await_some_within(WAIT, what, probe)
}

/// Polls `probe` until it returns a value, for the dilated `max` at most.
pub(crate) fn await_some_within<T>(max: Duration, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
  let deadline = Instant::now() + dilated(max);
  loop {
    if let Some(value) = probe() {
      return value;
    }
    assert!(Instant::now() < deadline, "timed out waiting for {what}");
    sleep(dilated(Duration::from_millis(1)));
  }
}

/// `Await.result(source.runWith(Sink.seq), 3.seconds)`: the elements of a source that completes.
pub(crate) fn await_seq<T: Clone + Send + 'static, Mat: Send + 'static>(
  source: &Source<T, Mat>,
  materializer: &StreamMaterializer,
) -> Vec<T> {
  let sink = Sink::from_graph(GraphFragment::from_stage(GraphSeqSink::new()));
  let elements = source.run_with(&sink, materializer).expect("the stream runs");
  assert_eq!(await_some("the end of the stream", || elements.terminal()), Ok(()));
  elements.elements()
}
