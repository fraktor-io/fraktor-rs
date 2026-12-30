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

//! Runner, value sinks, and linear operators shared by the stream examples and their tests.
//!
//! `Sink` has no `fold`, `seq`, or `foreach` constructor yet, and `Flow` has no method for `filter`,
//! `grouped`, `mapConcat`, `take`, or `limit`. The functions below build them from public parts.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:259,343,437`.

mod stage_sink;
mod stage_source;
mod stream_runner;
mod typed_actor_runner;

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  dsl::{Flow, Sink},
  graph_ops::{GraphFlow, GraphFragment},
  operators::{
    basic_sources_sinks::{HeadSink, SinkValue},
    sink::{ForeachSink, SinkCompletion},
    AccumulateStage,
  },
  traversal::{Keep, NotUsed},
};
pub use stage_sink::StageSink;
pub use stage_source::StageSource;
pub use stream_runner::StreamRunner;
pub use typed_actor_runner::TypedActorRunner;

/// `Sink.fold`: folds all elements and materializes the result (`Flow.fold` into `Sink.head`, as in Pekko).
#[must_use]
pub fn fold_sink<T, U>(zero: U, f: impl Fn(&mut U, T) + Send + Sync + 'static) -> Sink<T, SinkValue<U>>
where
  T: Send + 'static,
  U: Clone + Send + Sync + 'static,
{
  let head = Sink::from_graph(GraphFragment::from_stage(StageSink::new(HeadSink::new())));
  Flow::from_graph(GraphFlow::from_flow_stage(AccumulateStage::fold(zero, f))).to_mat(head, Keep::right)
}

/// `Sink.seq`: materializes all elements in order. Pekko has a stage of its own for it; this is a fold into a `Vec`.
#[must_use]
pub fn seq_sink<T: Clone + Send + Sync + 'static>() -> Sink<T, SinkValue<Vec<T>>> {
  fold_sink(Vec::new(), Vec::push)
}

/// `Sink.foreach`: calls `f` for each element and materializes the completion of the stream.
#[must_use]
pub fn foreach_sink<T: Send + 'static>(f: impl Fn(T) + Send + Sync + 'static) -> Sink<T, SinkCompletion> {
  Sink::from_graph(GraphFragment::from_stage(StageSink::new(ForeachSink::new(f))))
}

/// Uses the operators of [`FlowWithContext`] on elements without a context.
///
/// Each element passes `operators` with `()` as its context.
#[must_use]
pub fn plain_flow<T, U>(
  operators: impl FnOnce(FlowWithContext<(T, ()), T, ()>) -> FlowWithContext<(T, ()), U, ()>,
) -> Flow<T, U, NotUsed>
where
  T: Send + 'static,
  U: Send + 'static,
{
  Flow::from_function(|element| (element, ()))
    .via(operators(FlowWithContext::identity()).as_flow())
    .via(Flow::from_function(|(element, ())| element))
}
