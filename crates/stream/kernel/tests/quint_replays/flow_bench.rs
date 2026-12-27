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

//! A flow between two stages that a test writes by hand, on one interpreter.

use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage},
  interpreter::GraphInterpreter,
  shape::{Inlet, Outlet},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageLogic},
  traversal::NotUsed,
};

struct EndStage<S> {
  inlets: usize,
  shape: fn(usize) -> S,
  attach: Box<dyn Fn(&mut StageLogic) + Send + Sync>,
}

impl<S: 'static> GraphStage for EndStage<S> {
  type Mat = NotUsed;
  type Shape = S;

  fn inlet_count(&self) -> usize {
    self.inlets
  }

  fn outlet_count(&self) -> usize {
    1 - self.inlets
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    (self.attach)(&mut logic);
    Ok((logic, NotUsed))
  }
}

/// Materializes `source ~> flow ~> sink`. The source is stage 0; the index of the sink is returned.
pub(crate) fn flow_between<I, O, Out, In>(
  flow: &Flow<I, O, NotUsed>,
  source: impl Fn() -> Out + Send + Sync + 'static,
  sink: impl Fn() -> In + Send + Sync + 'static,
) -> (GraphInterpreter, usize)
where
  I: Send + 'static,
  O: Send + 'static,
  Out: OutHandler + 'static,
  In: InHandler + 'static,
{
  let mut builder = GraphDsl::new();
  let first = builder.add(EndStage {
    inlets: 0,
    shape: |stage| Outlet::<I>::new(stage, 0),
    attach: Box::new(move |logic| logic.set_out_handler(0, Box::new(source()))),
  });
  let (shape, _) = flow.graph().add_to(&mut builder).expect("the flow is composed correctly");
  let last = builder.add(EndStage {
    inlets: 1,
    shape: |stage| Inlet::<O>::new(stage, 0),
    attach: Box::new(move |logic| logic.set_in_handler(0, Box::new(sink()))),
  });
  builder.connect(first, shape.inlet()).expect("the inlet of the flow is open");
  builder.connect(shape.outlet(), last).expect("the outlet of the flow is open");
  let graph = builder.build_closed().expect("every port is wired");
  let (interpreter, _) = graph.materialize(&MaterializationEnv::empty()).expect("the flow runs in one island");
  (interpreter, graph.stage_count() - 1)
}
