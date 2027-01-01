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

//! Materializes a `Source` and a `Sink` into an interpreter that the test drives step by step.

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  interpreter::GraphInterpreter,
  stage::MaterializationEnv,
  stage_actor::StreamSupervisor,
};

/// Returns the interpreter, not started yet, and both materialized values.
///
/// The stages of `source` come first, so a source of one stage is stage 0.
pub fn connect<T: Send + 'static, A: Send + 'static, B: Send + 'static>(
  sup: &StreamSupervisor,
  source: &Source<T, A>,
  sink: &Sink<T, B>,
) -> Result<(GraphInterpreter, A, B), StreamError> {
  let mut builder = GraphDsl::new();
  let (outlet, left) = source.graph().add_to(&mut builder).expect("source");
  let (inlet, right) = sink.graph().add_to(&mut builder).expect("sink");
  builder.connect(outlet, inlet).expect("one connection");
  let values = builder.combine(left, right, |a, b| (a, b)).expect("both values");
  let graph = builder.build(values).expect("a closed graph");
  let (interpreter, (a, b)) = graph.materialize(&MaterializationEnv::empty().with_supervisor(sup.clone()))?;
  Ok((interpreter.with_supervisor(sup.clone()), a, b))
}
