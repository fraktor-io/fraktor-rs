// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One flow stage between a source and a sink that a test drives.

use fraktor_stream_kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  kernel::{
    attributes::Attributes,
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    operators::TypedFlowStage,
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  },
};
use std::{
  marker::PhantomData,
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

struct Upstream;
impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}
struct Collector<T>(Arc<Mutex<Vec<T>>>);
impl<T: Send + 'static> InHandler for Collector<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(cx.grab(InletId::new(0))?);
    Ok(())
  }
  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    panic!("unexpected stage failure: {error:?}")
  }
}

/// One stage on the real interpreter, with demand for one element at a time.
pub(super) struct Pipe<I, O> {
  graph: GraphInterpreter,
  timers: StageTimerRegistry,
  clock: Arc<ManualClock>,
  pub(super) output: Arc<Mutex<Vec<O>>>,
  input: PhantomData<I>,
}

impl<I: Send + 'static, O: Send + 'static> Pipe<I, O> {
  pub(super) fn with_clock(stage: impl TypedFlowStage<In = I, Out = O>, clock: Arc<ManualClock>) -> Self {
    let timers = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let env = MaterializationEnv::empty().with_timers(timers.clone());
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env).with_stage_id(1);
    let (operator, _) = stage.create_logic_and_materialized_value(0, 1, &cx).unwrap();
    let output = Arc::new(Mutex::new(Vec::new()));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Upstream));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Collector(output.clone())));
    let mut graph = GraphInterpreter::new(
      vec![source, operator, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    graph.execute(100);
    let mut pipe = Self { graph, timers, clock, output, input: PhantomData };
    pipe.pull();
    pipe
  }
  pub(super) fn cancel(&mut self) {
    self.graph.with_stage_context(2, |cx| cx.cancel(InletId::new(0), None)).unwrap();
    self.graph.execute(100);
  }
  /// Whether the stage has cancelled its upstream, whose logic is then gone.
  pub(super) fn is_stopped(&mut self) -> bool {
    self.graph.with_stage_context(0, |cx| cx.is_closed_out(OutletId::new(0))).is_none_or(|closed| closed)
  }
  fn pull(&mut self) {
    self.graph.with_stage_context(2, |cx| cx.pull(InletId::new(0)).unwrap()).unwrap();
    self.graph.execute(100);
  }
  pub(super) fn push(&mut self, input: I) {
    self.graph.with_stage_context(0, |cx| cx.push(OutletId::new(0), input).unwrap()).unwrap();
    self.graph.execute(100);
  }
  pub(super) fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.timers.fire_due(&mut self.graph, 100);
  }
  pub(super) fn run(&mut self, input: I) -> Vec<O> {
    self.push(input);
    assert!(!self.is_stopped(), "the stage failed");
    self.drain()
  }
  /// Whether the retry timer of the decoder runs. Its sampling timer always does.
  pub(super) fn is_retrying(&self) -> bool {
    self.timers.slot(1, TimerKey::new(0)).is_some_and(|slot| slot.is_active())
  }
  pub(super) fn drain(&mut self) -> Vec<O> {
    if self.is_retrying() {
      return Vec::new();
    }
    for _ in 0..16 {
      if self.graph.with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0))).unwrap() {
        return mem::take(&mut self.output.lock().unwrap());
      }
      self.pull();
    }
    panic!("stage did not resume upstream demand")
  }
}
