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

//! Sub-flow of data elements produced by `group_by` (`SubFlow`, `SubFlow.scala:23-73`,
//! `SubFlowImpl.scala:21-57`).

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::num::NonZeroUsize;

use fraktor_stream_domain::{graph_ops::GraphWiringError, supervision::SupervisionOutcome};

use super::{Flow, RunnableGraph, Sink, Source};
use crate::kernel::{
  attributes::Attributes,
  buffer::release,
  error::StreamError,
  graph_ops::{GraphFlow, PortOps},
  io::IllegalArgumentError,
  operators::{
    flatten::{FlattenStage, FlattenSubSource},
    ops::TakeStage,
    windowing::GroupedWeightedStage,
    BufferStage, FlowStage, OverflowStrategy, SinkStage, TakeWhileStage, TypedFlowStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::{prefix_and_tail::PrefixAndTailStage, sink::SubSink, source::SubSource},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// A "stream of streams" sub-flow of data elements produced by `group_by` (`SubFlow`,
/// `SubFlow.scala:23-73`).
///
/// Sub-flows do not contribute to the super-flow's materialized value because each substream is
/// materialized later while the graph runs.
pub struct SubFlow<Parent, In, Out> {
  parent: Parent,
  sub_flow: Flow<In, Out, NotUsed>,
}

impl<Parent: Clone, In, Out> Clone for SubFlow<Parent, In, Out> {
  fn clone(&self) -> Self {
    Self { parent: self.parent.clone(), sub_flow: self.sub_flow.clone() }
  }
}

impl<Parent, In: Send + 'static> SubFlow<Parent, In, In> {
  pub(crate) fn new(parent: Parent) -> Self {
    Self { parent, sub_flow: Flow::from_graph(GraphFlow::identity()) }
  }
}

impl<Parent, In: Send + 'static, Out: Send + 'static> SubFlow<Parent, In, Out> {
  /// Appends `flow` to each substream (`SubFlowImpl.via`, `SubFlowImpl.scala:40-41`).
  #[must_use]
  pub fn via<Next: Send + 'static, Mat2: Send + 'static>(
    self,
    flow: Flow<Out, Next, Mat2>,
  ) -> SubFlow<Parent, In, Next> {
    SubFlow { parent: self.parent, sub_flow: self.sub_flow.via(flow) }
  }

  /// Appends a [`TypedFlowStage`] to each substream.
  #[must_use]
  pub fn via_stage<S: TypedFlowStage<In = Out>>(self, stage: S) -> SubFlow<Parent, In, S::Out>
  where
    S::Out: Send + 'static,
  {
    SubFlow { parent: self.parent, sub_flow: self.sub_flow.via_stage(stage) }
  }

  /// Transforms each element of every substream with `f` (`FlowOps.map`).
  #[must_use]
  pub fn map<Next: Send + 'static>(self, f: impl Fn(Out) -> Next + Send + Sync + 'static) -> SubFlow<Parent, In, Next> {
    self.via(Flow::from_function(f))
  }

  /// Chunks up to `n` elements of each substream into a `Vec` (`FlowOps.grouped`,
  /// `Flow.scala:1839-1840`).
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`] when `n <= 0`.
  pub fn grouped(self, n: i64) -> Result<SubFlow<Parent, In, Vec<Out>>, IllegalArgumentError> {
    let stage = GroupedWeightedStage::try_with_describe(n, |_| 1, |_| String::new())?;
    Ok(self.via_stage(stage))
  }

  /// Buffers up to `size` elements in each substream using `strategy` (`FlowOps.buffer`).
  #[must_use]
  pub fn buffer(self, size: u32, strategy: OverflowStrategy) -> Self {
    self.via_stage(BufferStage::new(size, strategy))
  }

  /// Emits at most `count` elements from each substream (`FlowOps.take`, `Flow.scala:2380`).
  #[must_use]
  pub fn take(self, count: i64) -> Self {
    self.via_stage(TakeStage::new(count))
  }

  /// Emits elements from each substream while `p` holds (`FlowOps.takeWhile`,
  /// `Flow.scala:1689-1731`).
  #[must_use]
  pub fn take_while(self, p: impl Fn(&Out) -> bool + Send + Sync + 'static, inclusive: bool) -> Self {
    self.via_stage(TakeWhileStage::new(p, inclusive))
  }

  /// Splits each substream into its first `n` elements and a [`Source`] of the remaining elements
  /// (`FlowOps.prefixAndTail`, `Flow.scala:2638-2639`).
  #[must_use]
  pub fn prefix_and_tail(self, n: usize) -> SubFlow<Parent, In, (Vec<Out>, Source<Out>)> {
    self.via_stage(PrefixAndTailStage::new(n)).map(|(prefix, tail)| (prefix, Source::from_stage("subSource", tail)))
  }

  /// Replaces the attributes of the substream flow (`SubFlowImpl.withAttributes`,
  /// `SubFlowImpl.scala:43-44`).
  #[must_use]
  pub fn with_attributes(self, attributes: Attributes) -> Self {
    Self { parent: self.parent, sub_flow: self.sub_flow.with_attributes(attributes) }
  }

  /// Combines `attributes` onto the substream flow (`SubFlowImpl.addAttributes`,
  /// `SubFlowImpl.scala:46-47`).
  #[must_use]
  pub fn add_attributes(self, attributes: Attributes) -> Self {
    Self { parent: self.parent, sub_flow: self.sub_flow.add_attributes(attributes) }
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) to the substream flow
  /// (`SubFlowImpl.named`, `SubFlowImpl.scala:49-50`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    Self { parent: self.parent, sub_flow: self.sub_flow.named(name) }
  }

  /// Marks the substream flow with an async boundary (`SubFlowImpl.async`, `SubFlowImpl.scala:52`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    Self { parent: self.parent, sub_flow: self.sub_flow.async_boundary() }
  }
}

impl<In: Send + 'static, Out: Send + 'static, Mat: Send + 'static> SubFlow<Source<SubSource<In>, Mat>, In, Out> {
  /// Flattens substreams back into the super-source without a parallelism limit
  /// (`SubFlow.mergeSubstreams`, `SubFlow.scala:51`).
  #[must_use]
  pub fn merge_substreams(self) -> Source<Out, Mat> {
    self.merge_substreams_with_parallelism(NonZeroUsize::MAX)
  }

  /// Flattens substreams back into the super-source, running at most `parallelism` substreams
  /// concurrently (`SubFlow.mergeSubstreamsWithParallelism`, `SubFlow.scala:59`, `Flow.scala:2726-2731`).
  #[must_use]
  pub fn merge_substreams_with_parallelism(self, parallelism: NonZeroUsize) -> Source<Out, Mat> {
    self.parent.via(flatten_substreams(self.sub_flow, parallelism))
  }

  /// Flattens substreams back into the super-source by concatenating them one at a time
  /// (`SubFlow.concatSubstreams`, `SubFlow.scala:72`).
  #[must_use]
  pub fn concat_substreams(self) -> Source<Out, Mat> {
    self.merge_substreams_with_parallelism(NonZeroUsize::MIN)
  }

  /// Attaches `sink` to each substream, closing the overall graph into a [`RunnableGraph`]
  /// (`SubFlow.to`, `SubFlow.scala:40`, `Flow.scala:2732-2734`).
  #[must_use]
  pub fn to<Mat2: Send + 'static>(self, sink: Sink<Out, Mat2>) -> RunnableGraph<Mat> {
    self.parent.to(run_each_substream(self.sub_flow.to_mat(sink, Keep::left)))
  }
}

impl<Up: Send + 'static, In: Send + 'static, Out: Send + 'static, Mat: Send + 'static>
  SubFlow<Flow<Up, SubSource<In>, Mat>, In, Out>
{
  /// Flattens substreams back into the super-flow without a parallelism limit
  /// (`SubFlow.mergeSubstreams`, `SubFlow.scala:51`).
  #[must_use]
  pub fn merge_substreams(self) -> Flow<Up, Out, Mat> {
    self.merge_substreams_with_parallelism(NonZeroUsize::MAX)
  }

  /// Flattens substreams back into the super-flow, running at most `parallelism` substreams
  /// concurrently (`SubFlow.mergeSubstreamsWithParallelism`, `SubFlow.scala:59`, `Flow.scala:2726-2731`).
  #[must_use]
  pub fn merge_substreams_with_parallelism(self, parallelism: NonZeroUsize) -> Flow<Up, Out, Mat> {
    self.parent.via(flatten_substreams(self.sub_flow, parallelism))
  }

  /// Flattens substreams back into the super-flow by concatenating them one at a time
  /// (`SubFlow.concatSubstreams`, `SubFlow.scala:72`).
  #[must_use]
  pub fn concat_substreams(self) -> Flow<Up, Out, Mat> {
    self.merge_substreams_with_parallelism(NonZeroUsize::MIN)
  }

  /// Attaches `sink` to each substream, closing the super-flow into a [`Sink`]
  /// (`SubFlow.to`, `SubFlow.scala:40`, `Flow.scala:2732-2734`).
  #[must_use]
  pub fn to<Mat2: Send + 'static>(self, sink: Sink<Out, Mat2>) -> Sink<Up, Mat> {
    self.parent.to_mat(run_each_substream(self.sub_flow.to_mat(sink, Keep::left)), Keep::left)
  }
}

impl<'a, In: Send + 'static, Out: Send + 'static> SubFlow<PortOps<'a, SubSource<In>>, In, Out> {
  /// Flattens substreams back into the [`PortOps`] chain without a parallelism limit
  /// (`SubFlow.mergeSubstreams`, `SubFlow.scala:51`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if wiring the merge back into the graph fails.
  pub fn merge_substreams(self) -> Result<PortOps<'a, Out>, GraphWiringError> {
    self.merge_substreams_with_parallelism(NonZeroUsize::MAX)
  }

  /// Flattens substreams back into the [`PortOps`] chain with the given `parallelism`
  /// (`SubFlow.mergeSubstreamsWithParallelism`, `SubFlow.scala:59`, `Flow.scala:2726-2731`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if wiring the merge back into the graph fails.
  pub fn merge_substreams_with_parallelism(
    self,
    parallelism: NonZeroUsize,
  ) -> Result<PortOps<'a, Out>, GraphWiringError> {
    self.parent.via_flow(flatten_substreams(self.sub_flow, parallelism))
  }

  /// Flattens substreams back into the [`PortOps`] chain by concatenating them one at a time
  /// (`SubFlow.concatSubstreams`, `SubFlow.scala:72`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if wiring the merge back into the graph fails.
  pub fn concat_substreams(self) -> Result<PortOps<'a, Out>, GraphWiringError> {
    self.merge_substreams_with_parallelism(NonZeroUsize::MIN)
  }

  /// Attaches `sink` to each substream, closing this [`PortOps`] branch
  /// (`SubFlow.to`, `SubFlow.scala:40`, `Flow.scala:2732-2734`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError`] if wiring the substream runner sink fails.
  pub fn to<Mat2: Send + 'static>(self, sink: Sink<Out, Mat2>) -> Result<(), GraphWiringError> {
    self.parent.connect_sink(run_each_substream(self.sub_flow.to_mat(sink, Keep::left)))
  }
}

/// Maps each `SubSource<In>` to a `FlattenSubSource<Out>` bound to `sub_flow` and merges them
/// with `FlattenStage::merge(parallelism)` (`Flow.scala:2726-2731`, `StreamOfStreams.scala:214-231`).
fn flatten_substreams<In: Send + 'static, Out: Send + 'static>(
  sub_flow: Flow<In, Out, NotUsed>,
  parallelism: NonZeroUsize,
) -> Flow<SubSource<In>, Out, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(BindSubstreamStage { sub_flow }))
    .via_stage(FlattenStage::merge(parallelism))
}

/// Materializes every incoming `SubSource<In>` into `sink` using the interpreter's materializer
/// (`Flow.scala:2732-2734`).
fn run_each_substream<In: Send + 'static>(sink: Sink<In, NotUsed>) -> Sink<SubSource<In>, NotUsed> {
  Sink::from_stage(RunSubstreamSink { sink })
}

struct BindSubstreamStage<In, Out> {
  sub_flow: Flow<In, Out, NotUsed>,
}

struct BindSubstreamHandler<In, Out> {
  sub_flow: Flow<In, Out, NotUsed>,
  inherited: Attributes,
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for BindSubstreamHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let sub_source = cx.grab::<SubSource<In>>(IN)?;
    let source = Source::from_stage("subSource", sub_source).via(self.sub_flow.clone());
    let host = cx.sub_fusing_materializer().cloned();
    let inherited = self.inherited.clone();
    let binder: FlattenSubSource<Out> = Box::new(move |sub_sink: SubSink<Out>| {
      let host =
        host.ok_or_else(|| StreamError::from_message("substreams need a materializer that runs their island"))?;
      let graph = source.to(Sink::from_stage(sub_sink)).under(&inherited).closed()?;
      host.materialize_graph(&graph).map(drop)
    });
    cx.push(OUT, binder).map_err(StreamError::from_protocol)
  }
}

struct PullUpstream;

impl OutHandler for PullUpstream {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for BindSubstreamStage<In, Out> {
  type In = SubSource<In>;
  type Out = FlattenSubSource<Out>;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for BindSubstreamStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("map");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(
      0,
      Box::new(BindSubstreamHandler { sub_flow: self.sub_flow.clone(), inherited: cx.inherited().clone() }),
    );
    logic.set_out_handler(0, Box::new(PullUpstream));
    Ok((logic, NotUsed))
  }
}

struct RunSubstreamSink<In> {
  sink: Sink<In, NotUsed>,
}

/// Runs each substream without the attributes of the enclosing graph, unlike
/// [`BindSubstreamHandler`].
///
/// Pekko's `to` calls `runWith` on the plain materializer of the interpreter (`Flow.scala:2732-2734`,
/// `ActorGraphInterpreter.scala:685,696`). `runWith` ends in `materializer.materialize(this)`
/// (`Source.scala:154-155`, `Flow.scala:809`), which starts from the defaults of the materializer and
/// the attributes of the nested graph (`PhasedFusingActorMaterializer.scala:475-476,495`). Only
/// `FlattenMerge` passes `enclosingAttributes` on (`StreamOfStreams.scala:229-230`).
///
/// The runner itself follows the enclosing supervision strategy: `runWith` is the function of a
/// `Sink.foreach` (`Flow.scala:2732-2734`), which is a `map` (`Sink.scala:343-344`). A substream that
/// cannot be materialized fails the runner under `Stop`, and otherwise the runner asks for the next one
/// (`Ops.scala:68-80`).
struct RunSubstreamHandler<In> {
  sink: Sink<In, NotUsed>,
  decider: SupervisionDecider,
}

impl<In: Send + 'static> InHandler for RunSubstreamHandler<In> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let sub_source = cx.grab::<SubSource<In>>(IN)?;
    let host = cx
      .sub_fusing_materializer()
      .ok_or_else(|| StreamError::from_message("substreams need a materializer that runs their island"))?;
    let graph = Source::from_stage("subSource", sub_source).to(self.sink.clone());
    if let Err(error) = StreamError::catching(|| graph.run(host.delegate())).and_then(|value| value) {
      let failure = match StreamError::catching(|| self.decider.resolve_outcome(&error)) {
        | Ok(SupervisionOutcome::FailStage) => Some(error),
        | Ok(SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull) => {
          release(error);
          None
        },
        | Err(decider_panic) => {
          release(error);
          Some(decider_panic)
        },
      };
      if let Some(failure) = failure {
        cx.fail_stage(failure);
        return Ok(());
      }
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<In: Send + 'static> SinkStage for RunSubstreamSink<In> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decider = cx.inherited().supervision_decider();
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label("foreachSink");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(0, Box::new(RunSubstreamHandler { sink: self.sink.clone(), decider }));
    logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    Ok((logic, NotUsed))
  }
}
