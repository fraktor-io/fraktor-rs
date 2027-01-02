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

//! Reusable stream `Source` blueprint (`Source.single`, `Source.failed`, `Source.fromPublisher`,
//! `SourceSpec.scala:56-64`).

use alloc::{boxed::Box, string::String, vec::Vec};
use core::{error::Error, fmt, iter, num::NonZeroUsize, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{marker::LogMarkerAdapter, LogMarker, LogPublisher},
    scheduler::Cancellable,
  },
  drop_one_by_one::DropOneByOne,
  UserValue,
};
use fraktor_stream_domain::{
  graph_ops::PortName,
  traversal::{SourceStageKind, ViaIdentity, ViaStrategy},
};

use super::{
  setup_stage::{SetupStage, SETUP},
  source_stage_graph::SourceStageGraph,
  Flow, RunnableGraph, Sink, SubFlow,
};
use crate::kernel::{
  attributes::Attributes,
  boundary::{virtual_processor::VirtualProcessor, Publisher, Subscriber},
  error::StreamError,
  graph_ops::{junction::JunctionConfigError, zip_unzip::latest_with::ZipLatestWith, GraphFlow, GraphFragment},
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::{MaybePromise, MaybeSource, NeverSource, SinkValue, TickSource},
    collect::{CollectFirstStage, CollectWhileStage},
    concat::PresentedSource,
    filter::FilterStage,
    flatten::{FlattenStage, MapConcatStage},
    ops::{CollectStage, DropStage, TakeStage},
    recover::RecoverSource,
    stateful_map_concat::{StatefulMapConcatAccumulator, StatefulMapConcatStage},
    value_presented::{EmptySource, FailedSource, IterableSource, SingleSource, ValuePresentedSource},
    windowing::LimitWeightedStage,
    zip_with_index::ZipWithIndexStage,
    LogStage, LogWithMarkerStage, MapStage, SourceStage, TakeWhileStage, TypedFlowStage,
  },
  shape::{FlowShape, Outlet},
  substream::{sink::SubSink, source::SubSource, GroupByStage},
  sync::Arc,
  traversal::{Keep, NotUsed, SourceModule, TraversalBuilder},
};

#[cfg(test)]
#[path = "source_test.rs"]
mod tests;

/// A reusable stream producer blueprint emitting elements of type `Out` and materializing `Mat`.
pub struct Source<Out, Mat = NotUsed> {
  graph: GraphFragment<Outlet<Out>, Mat>,
}

impl<Out, Mat> Clone for Source<Out, Mat> {
  fn clone(&self) -> Self {
    Self { graph: self.graph.clone() }
  }
}

impl<Out: Send + 'static> Source<Out> {
  /// Completes at once without an element (`Source.empty`, `Source.scala:580-582`).
  ///
  /// `switchMap` does not run this source. It runs a source that is made from it, for example with
  /// other attributes or another materialized value.
  #[must_use]
  pub fn empty() -> Self {
    Self { graph: EmptySource::graph() }
  }

  /// Emits exactly one `element` upon demand and then completes (`Source.single`,
  /// `Source.scala:479`).
  #[must_use]
  pub fn single(element: Out) -> Self
  where
    Out: Clone + Sync,
  {
    Self { graph: GraphFragment::from_stage(SingleSource::new(element)) }
  }

  /// Emits each element of `elements` in order upon demand and then completes (`Source.apply`,
  /// `Source.scala:437`). Without elements this is [`Source::empty`], and with one [`Source::single`]
  /// (`Source.scala:440-441`).
  #[must_use]
  pub fn from_vec(elements: Vec<Out>) -> Self
  where
    Out: Clone + Sync,
  {
    match SourceStageKind::of_element_count(elements.len()) {
      | SourceStageKind::Empty => Self::empty(),
      | SourceStageKind::Single => elements.into_iter().next().map_or_else(Self::empty, Self::single),
      | SourceStageKind::Iterable | SourceStageKind::Failed | SourceStageKind::Other => {
        Self { graph: GraphFragment::from_stage(IterableSource::new(elements)) }
      },
    }
  }

  /// Emits `elements` and then fails with `error`.
  #[must_use]
  pub fn from_vec_then_fail(elements: Vec<Out>, error: StreamError) -> Self
  where
    Out: Clone + Sync,
  {
    let (elements, error) = (Arc::new(DropOneByOne(elements)), UserValue::new(error));
    let source = RecoverSource::<Out>::from_graph(move || {
      let (elements, mut error) = (elements.clone(), DropOneByOne(Some(error.clone())));
      let mut next = 0;
      iter::from_fn(move || {
        let element = elements.get(next).cloned();
        next += 1;
        element.map(Ok).or_else(|| error.take().map(Err))
      })
    });
    let outlet = PortName::new("IterableSource", "out");
    Self { graph: GraphFragment::from_stage(SourceStageGraph::new("iterableSource", outlet, source)) }
  }

  /// Fails immediately with `error` (`Source.failed`, `Source.scala:602`).
  #[must_use]
  pub fn failed(error: StreamError) -> Self {
    Self { graph: GraphFragment::from_stage(FailedSource::new(error)) }
  }

  /// Never emits an element, never completes, and never fails (`Source.never`, `Source.scala:621`).
  ///
  /// The stream ends when it is cancelled or its materializer shuts down.
  #[must_use]
  pub fn never() -> Self {
    Self::from_stage("neverSource", NeverSource)
  }

  /// Adapts an existing [`Publisher`] into a `Source` (`Source.fromPublisher`, `Source.scala:287`).
  ///
  /// The consumer subscribes to it: the actor of the next stage, or the subscriber of the next sink.
  #[must_use]
  pub fn from_publisher(publisher: Arc<dyn Publisher<Out>>) -> Self {
    let module = SourceModule::new(move |_| Ok((publisher.clone(), NotUsed)));
    Self {
      graph: GraphFragment::new(move |builder| {
        Ok(builder.add_source_module(PortName::new("PublisherSource", "out"), module))
      }),
    }
  }
}

impl<Out: Send + 'static> Source<Out, Arc<dyn Subscriber<Out>>> {
  /// Creates a source that is materialized as the [`Subscriber`] it gets its elements from
  /// (`Source.asSubscriber`, `Source.scala:712-713`).
  ///
  /// The subscriber takes one publisher, before or after the stream has started, and cancels every other
  /// one. Its signals run on the thread of the publisher.
  #[must_use]
  pub fn as_subscriber() -> Self {
    let module = SourceModule::new(|_| {
      let processor = VirtualProcessor::new();
      let publisher: Box<dyn Publisher<Out>> = Box::new(processor.clone());
      let subscriber: Box<dyn Subscriber<Out>> = Box::new(processor);
      Ok((Arc::from(publisher), Arc::<dyn Subscriber<Out>>::from(subscriber)))
    });
    let graph = GraphFragment::new(move |builder| {
      Ok(builder.add_source_module(PortName::new("SubscriberSource", "out"), module))
    });
    Self { graph }.named("subscriberSource")
  }
}

impl<Out: Send + 'static> Source<Out, MaybePromise<Out>> {
  /// Creates a source that emits the element its materialized promise is completed with, or
  /// completes empty for `None` (`Source.maybe`, `Source.scala:595`).
  #[must_use]
  pub fn maybe() -> Self {
    Self::from_stage("maybeSource", MaybeSource::new())
  }
}

impl<Out: Clone + Send + Sync + 'static> Source<Out, Arc<dyn Cancellable>> {
  /// Emits `tick` after `initial_delay` and then again `interval` after each tick (`Source.tick`,
  /// `Source.scala:472`).
  ///
  /// A tick that meets no demand is lost. A later demand waits for the next tick.
  ///
  /// The materialized [`Cancellable`] completes the stream. It answers `true` to the first cancellation only, also
  /// when the stream has ended before.
  #[must_use]
  pub fn tick(initial_delay: Duration, interval: Duration, tick: Out) -> Self {
    Self::from_stage("TickSource", TickSource::new(initial_delay, interval, tick))
  }
}

impl<Out: Send + 'static, Mat: Send + 'static> Source<Out, Mat> {
  /// Wraps a graph with one open outlet and its attributes (`Source.fromGraph`, `Source.scala:380`).
  #[must_use]
  pub const fn from_graph(graph: GraphFragment<Outlet<Out>, Mat>) -> Self {
    Self { graph }
  }

  /// Returns the graph of this source, to import it into a
  /// [`GraphDsl`](crate::kernel::graph_ops::GraphDsl) (`Source` is a `Graph[SourceShape]`).
  #[must_use]
  pub const fn graph(&self) -> &GraphFragment<Outlet<Out>, Mat> {
    &self.graph
  }

  /// Returns what this source shows of itself without being run, if it is one stage and nothing else
  /// (`TraversalBuilder.getValuePresentedSource`, `TraversalBuilder.scala:396-433`).
  pub(crate) fn presented(&self) -> Option<PresentedSource<Out>> {
    match TraversalBuilder::get_value_presented_source(&self.graph)? {
      | ValuePresentedSource::Empty(_) => None,
      | ValuePresentedSource::Single(stage) => stage.source().presented(),
      | ValuePresentedSource::Iterable(stage) => stage.source().presented(),
      | ValuePresentedSource::Failed(stage) => Some(PresentedSource::Failed(stage.failure().clone())),
    }
  }

  pub(crate) fn into_graph(self) -> GraphFragment<Outlet<Out>, Mat> {
    self.graph
  }

  pub(crate) fn from_stage<S: SourceStage<Mat = Mat>>(label: &'static str, stage: S) -> Self {
    let outlet = PortName::of_stage::<S>("out", 0, 1);
    Self { graph: GraphFragment::from_stage(SourceStageGraph::new(label, outlet, stage)) }
  }

  /// Defers source construction until the stream starts, exposing the materializer and the
  /// [`Attributes`] of this source (`Source.fromMaterializer`, `Source.scala:400`).
  ///
  /// The materialized value completes with the one of the created source, or with the error of
  /// `factory`, which also fails the stream.
  #[must_use]
  pub fn from_materializer(
    factory: impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + Send + Sync + 'static,
  ) -> Source<Out, SinkValue<Mat>> {
    let stage = SetupStage::new(
      0,
      |stage| Outlet::new(stage, 0),
      "SetupSourceStage",
      move |materializer, attributes, _unused: SubSource<NotUsed>, elements: SubSink<Out>| {
        Ok(factory(materializer, attributes)?.to(Sink::from_stage(elements)))
      },
    );
    Source { graph: GraphFragment::from_stage(stage).named(SETUP) }
  }

  /// Returns this source's own [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    self.graph.attributes()
  }

  /// Replaces this source's attributes (`Source.withAttributes`).
  #[must_use]
  pub fn with_attributes(self, attributes: Attributes) -> Self {
    Self { graph: self.graph.with_attributes(attributes) }
  }

  /// Combines `attributes` onto this source (`Source.addAttributes`).
  #[must_use]
  pub fn add_attributes(self, attributes: Attributes) -> Self {
    Self { graph: self.graph.add_attributes(attributes) }
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`Source.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Runs this source in an island of its own, on an actor of its own (`Source.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Appends `flow` and keeps the materialized value of this source (`Source.via`).
  ///
  /// Returns this source itself if `flow` is [`GraphFlow::identity`] (`Source.scala:72-75`).
  #[must_use]
  pub fn via<Next: Send + 'static, Mat2: Send + 'static>(self, flow: Flow<Out, Next, Mat2>) -> Source<Next, Mat> {
    self.via_mat(flow, Keep::left)
  }

  /// Appends `flow` and combines both materialized values (`Source.viaMat`).
  ///
  /// [`GraphFlow::identity`] adds no stage if `combine` is [`Keep::left`], [`Keep::right`] or
  /// [`Keep::none`]. Any other function wires it in (`Source.scala:72-84`).
  #[must_use]
  pub fn via_mat<Next: Send + 'static, Mat2: Send + 'static, Mat3: Send + 'static>(
    self,
    flow: Flow<Out, Next, Mat2>,
    combine: impl Fn(Mat, Mat2) -> Mat3 + Send + Sync + 'static,
  ) -> Source<Next, Mat3> {
    let keep = Keep::kind_of::<Mat, Mat2>(&combine);
    // The identity has the same type on both sides, so `same_as` finds this source.
    match ViaIdentity::source(flow.graph().identity_value().is_some(), keep) {
      | ViaStrategy::ReturnLeft => {
        if let Some(graph) = self.graph.same_as() {
          return Source { graph };
        }
      },
      | ViaStrategy::MapLeft => {
        if let (Some(graph), Some(not_used)) = (self.graph.same_as::<_, Mat>(), flow.graph().identity_value()) {
          return Source { graph: graph.map_materialized_value(move |mat| combine(mat, not_used())) };
        }
      },
      | ViaStrategy::ReturnRight | ViaStrategy::MapRight | ViaStrategy::Compose => {},
    }
    let graph = GraphFragment::new(move |builder| {
      let (outlet, left) = self.graph().add_to(builder)?;
      let (shape, right): (FlowShape<Out, Next>, _) = flow.graph().add_to(builder)?;
      builder.connect(outlet, shape.inlet())?;
      Ok((shape.outlet(), builder.combine(left, right, combine)?))
    });
    Source { graph }
  }

  /// Turns each element into any number of elements with a state of its own (`Source.statefulMapConcat`,
  /// `Flow.scala:1299`): `create` returns a function with fresh state for every materialization.
  ///
  /// A panic of the function is supervised: `Resume` drops the element, and `Restart` also calls `create`
  /// again.
  #[must_use]
  pub fn stateful_map_concat<Next, F, I>(self, create: impl Fn() -> F + Send + Sync + 'static) -> Source<Next, Mat>
  where
    Next: Send + 'static,
    F: FnMut(Out) -> I + Send + 'static,
    I: IntoIterator<Item = Next>,
    I::IntoIter: Send + 'static,
  {
    self.via_stage(StatefulMapConcatStage::new(create))
  }

  /// Like [`stateful_map_concat`](Self::stateful_map_concat), also supervising the errors that the function
  /// or its elements return.
  #[must_use]
  pub fn try_stateful_map_concat<Next, F, I, E>(
    self,
    create: impl Fn() -> F + Send + Sync + 'static,
  ) -> Source<Next, Mat>
  where
    Next: Send + 'static,
    F: FnMut(Out) -> Result<I, E> + Send + 'static,
    I: IntoIterator<Item = Result<Next, E>>,
    I::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(StatefulMapConcatStage::try_new(create))
  }

  /// Like [`stateful_map_concat`](Self::stateful_map_concat), with an accumulator that can also emit
  /// elements once the upstream has completed (`StatefulMapConcatAccumulatorFactory`).
  #[must_use]
  pub fn stateful_map_concat_with<Next, A>(self, factory: impl Fn() -> A + Send + Sync + 'static) -> Source<Next, Mat>
  where
    Next: Send + 'static,
    A: StatefulMapConcatAccumulator<Out, Next> + 'static,
  {
    self.via_stage(StatefulMapConcatStage::with_accumulator(factory))
  }

  /// Transforms the materialized value of this source (`Source.mapMaterializedValue`).
  #[must_use]
  pub fn map_materialized_value<Mat2: Send + 'static>(
    self,
    map: impl Fn(Mat) -> Mat2 + Send + Sync + 'static,
  ) -> Source<Out, Mat2> {
    Source { graph: self.graph.map_materialized_value(map) }
  }

  /// Connects this `Source` to `sink` and keeps the materialized value of this source (`Source.to`).
  #[must_use]
  pub fn to<Mat2: Send + 'static>(self, sink: Sink<Out, Mat2>) -> RunnableGraph<Mat> {
    self.to_mat(sink, Keep::left)
  }

  /// Connects this `Source` to `sink` and combines both materialized values (`Source.toMat`).
  #[must_use]
  pub fn to_mat<Mat2: Send + 'static, Mat3: Send + 'static>(
    self,
    sink: Sink<Out, Mat2>,
    combine: impl Fn(Mat, Mat2) -> Mat3 + Send + Sync + 'static,
  ) -> RunnableGraph<Mat3> {
    RunnableGraph::from_parts(|builder| {
      let (outlet, left) = self.graph().add_to(builder)?;
      let (inlet, right) = sink.graph().add_to(builder)?;
      builder.connect(outlet, inlet)?;
      builder.combine(left, right, combine)
    })
  }

  /// Connects this `Source` to `sink`, runs the graph, and returns the materialized value of `sink`
  /// (`Source.runWith`).
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of [`RunnableGraph::run`].
  pub fn run_with<Mat2: Send + 'static>(
    &self,
    sink: &Sink<Out, Mat2>,
    materializer: &StreamMaterializer,
  ) -> Result<Mat2, StreamError> {
    self.clone().to_mat(sink.clone(), Keep::right).run(materializer)
  }

  /// Runs this source with [`Sink::reduce`] (`Source.runReduce`, `Source.scala:201-202`).
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of [`RunnableGraph::run`].
  pub fn run_reduce(
    &self,
    f: impl Fn(&mut Out, Out) + Send + Sync + 'static,
    materializer: &StreamMaterializer,
  ) -> Result<SinkValue<Out>, StreamError> {
    self.run_with(&Sink::reduce(f), materializer)
  }

  /// Appends a [`TypedFlowStage`] and keeps the materialized value of this source.
  #[must_use]
  pub fn via_stage<S: TypedFlowStage<In = Out>>(self, stage: S) -> Source<S::Out, Mat>
  where
    S::Out: Send + 'static,
  {
    self.via(Flow::from_graph(GraphFlow::from_flow_stage(stage)))
  }

  /// Emits elements while `p` holds and completes at the first one that it refuses, which is emitted
  /// as well if `inclusive` (`Source.takeWhile`, `Flow.scala:1689-1731`).
  ///
  /// A panic of `p` goes through the supervision strategy.
  #[must_use]
  pub fn take_while(self, p: impl Fn(&Out) -> bool + Send + Sync + 'static, inclusive: bool) -> Self {
    self.via_stage(TakeWhileStage::new(p, inclusive))
  }

  /// Does what [`take_while`](Self::take_while) does with a predicate that may fail. The supervision
  /// strategy decides about its `Err`, as about an exception thrown from `takeWhile`.
  #[must_use]
  pub fn try_take_while<E: Error + Send + Sync + 'static>(
    self,
    p: impl Fn(&Out) -> Result<bool, E> + Send + Sync + 'static,
    inclusive: bool,
  ) -> Self {
    self.via_stage(TakeWhileStage::try_new(p, inclusive))
  }

  /// Emits elements up to and including the first one that satisfies `p`, and then completes
  /// (`Source.takeUntil`, `Flow.scala:1708`).
  #[must_use]
  pub fn take_until(self, p: impl Fn(&Out) -> bool + Send + Sync + 'static) -> Self {
    self.take_while(move |element| !p(element), true)
  }

  /// Emits every element of the collection that `f` makes of an element, one per demand (`Source.mapConcat`,
  /// `Flow.scala:1159`).
  ///
  /// A panic of `f` or of its iterator goes to the supervision strategy.
  #[must_use]
  pub fn map_concat<T: Send + 'static, It>(self, f: impl Fn(Out) -> It + Send + Sync + 'static) -> Source<T, Mat>
  where
    It: IntoIterator<Item = T> + 'static,
    It::IntoIter: Send + 'static,
  {
    self.via_stage(MapConcatStage::new(f))
  }

  /// Like [`map_concat`](Self::map_concat); an `Err` of `f` or of its iterator goes to the supervision
  /// strategy as a thrown exception does.
  #[must_use]
  pub fn try_map_concat<T: Send + 'static, It, E>(
    self,
    f: impl Fn(Out) -> Result<It, E> + Send + Sync + 'static,
  ) -> Source<T, Mat>
  where
    It: IntoIterator<Item = Result<T, E>> + 'static,
    It::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(MapConcatStage::try_new(f))
  }

  /// Runs the source that `f` makes of an element, and emits its elements before it takes the next element
  /// (`flatMapConcat`, `Flow.scala:2802`).
  ///
  /// It completes when the upstream and the last source have completed, and fails as soon as one of them
  /// fails. A panic of `f` goes to the supervision strategy. A source is asked for an element ahead of the
  /// demand of the downstream.
  #[must_use]
  pub fn flat_map_concat<T: Send + 'static, M: Send + 'static>(
    self,
    f: impl Fn(Out) -> Source<T, M> + Send + Sync + 'static,
  ) -> Source<T, Mat> {
    self.via_stage(MapStage::new(f)).via_stage(FlattenStage::merge(NonZeroUsize::MIN))
  }

  /// Like [`flat_map_concat`](Self::flat_map_concat); an `Err` of `f` goes to the supervision strategy as a
  /// thrown exception does.
  #[must_use]
  pub fn try_flat_map_concat<T: Send + 'static, M: Send + 'static, E>(
    self,
    f: impl Fn(Out) -> Result<Source<T, M>, E> + Send + Sync + 'static,
  ) -> Source<T, Mat>
  where
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(MapStage::try_new(f)).via_stage(FlattenStage::merge(NonZeroUsize::MIN))
  }

  /// Fails with [`StreamLimitReachedError`](crate::kernel::error::StreamLimitReachedError) when more than
  /// `max` elements arrive (`Source.limit`, `Flow.scala:1927`).
  ///
  /// The elements within the limit are emitted first. With a negative `max` the first element fails the
  /// stream.
  #[must_use]
  pub fn limit(self, max: i64) -> Source<Out, Mat> {
    self.limit_weighted(max, |_| 1)
  }

  /// Fails with [`StreamLimitReachedError`](crate::kernel::error::StreamLimitReachedError) when the costs
  /// `cost(element)` add up to more than `max` (`Source.limitWeighted`, `Flow.scala:1953`).
  ///
  /// A panic of `cost` goes to the supervision strategy, which has no say in the limit.
  #[must_use]
  pub fn limit_weighted(self, max: i64, cost: impl Fn(&Out) -> i64 + Send + Sync + 'static) -> Source<Out, Mat> {
    self.via_stage(LimitWeightedStage::new(max, cost))
  }

  /// Like [`limit_weighted`](Self::limit_weighted); an `Err` of `cost` goes to the supervision strategy as
  /// a thrown exception does.
  #[must_use]
  pub fn try_limit_weighted<E>(
    self,
    max: i64,
    cost: impl Fn(&Out) -> Result<i64, E> + Send + Sync + 'static,
  ) -> Source<Out, Mat>
  where
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(LimitWeightedStage::try_new(max, cost))
  }

  /// Passes on the elements that satisfy `p` (`filter`, `Flow.scala:1569`).
  ///
  /// It drops elements also without a demand of the downstream, and holds the first one that satisfies `p`
  /// until the downstream asks for it. A panic of `p` goes through the supervision strategy.
  #[must_use]
  pub fn filter(self, p: impl Fn(&Out) -> bool + Send + Sync + 'static) -> Self {
    self.via(Flow::filtering(FilterStage::new(p)))
  }

  /// Passes on the elements that do not satisfy `p` (`filterNot`, `Flow.scala:1594-1595`).
  #[must_use]
  pub fn filter_not(self, p: impl Fn(&Out) -> bool + Send + Sync + 'static) -> Self {
    self.via(Flow::filtering_not(FilterStage::new(move |element| !p(element))))
  }

  /// Like [`filter`](Self::filter), and supervises an `Err` of `p` like a thrown exception.
  #[must_use]
  pub fn try_filter<E>(self, p: impl Fn(&Out) -> Result<bool, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    self.via(Flow::filtering(FilterStage::try_new(p)))
  }

  /// Like [`filter_not`](Self::filter_not), and supervises an `Err` of `p` like a thrown exception.
  #[must_use]
  pub fn try_filter_not<E>(self, p: impl Fn(&Out) -> Result<bool, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    self.via(Flow::filtering_not(FilterStage::try_new(move |element| p(element).map(|passes| !passes))))
  }

  /// Emits what `partial` answers `Some` for, and skips the other elements (`collect`, `Flow.scala:1764`).
  ///
  /// The supervision strategy decides about a panic of `partial`: `Stop` fails the stream, and `Resume` and
  /// `Restart` skip the element (`Ops.scala:257-265`). See also [`try_collect`](Self::try_collect).
  #[must_use]
  pub fn collect<Next: Send + 'static>(
    self,
    partial: impl Fn(Out) -> Option<Next> + Send + Sync + 'static,
  ) -> Source<Next, Mat> {
    self.via_stage(CollectStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect`](Self::collect), with a function that may fail. The supervision strategy decides about
  /// its error as about a panic, also where a panic cannot be caught.
  #[must_use]
  pub fn try_collect<Next: Send + 'static, E>(
    self,
    partial: impl Fn(Out) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Source<Next, Mat>
  where
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(CollectStage::new(move |element| partial(element).map_err(StreamError::from_error)))
  }

  /// Emits the first `Some` that `partial` answers and completes with it, which cancels the upstream
  /// (`collectFirst`, `Flow.scala:1783`). Elements before it are skipped.
  ///
  /// The supervision strategy decides about a panic of `partial`: `Stop` fails the stream, and `Resume` and
  /// `Restart` skip the element (`CollectFirst.scala:61-70`). See also [`try_collect_first`](Self::try_collect_first).
  #[must_use]
  pub fn collect_first<Next: Send + 'static>(
    self,
    partial: impl Fn(Out) -> Option<Next> + Send + Sync + 'static,
  ) -> Source<Next, Mat> {
    self.via_stage(CollectFirstStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect_first`](Self::collect_first), with a function that may fail. The supervision strategy decides
  /// about its error as about a panic, also where a panic cannot be caught.
  #[must_use]
  pub fn try_collect_first<Next: Send + 'static, E>(
    self,
    partial: impl Fn(Out) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Source<Next, Mat>
  where
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(CollectFirstStage::new(move |element| partial(element).map_err(StreamError::from_error)))
  }

  /// Emits what `partial` answers `Some` for, and completes at the first `None`, which cancels the upstream
  /// (`collectWhile`, `Flow.scala:1804`). Nothing is emitted for that element.
  ///
  /// The supervision strategy decides about a panic of `partial`: `Stop` fails the stream, and `Resume` and
  /// `Restart` skip the element (`CollectWhile.scala:59-68`). See also [`try_collect_while`](Self::try_collect_while).
  #[must_use]
  pub fn collect_while<Next: Send + 'static>(
    self,
    partial: impl Fn(Out) -> Option<Next> + Send + Sync + 'static,
  ) -> Source<Next, Mat> {
    self.via_stage(CollectWhileStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect_while`](Self::collect_while), with a function that may fail. The supervision strategy decides
  /// about its error as about a panic, also where a panic cannot be caught.
  #[must_use]
  pub fn try_collect_while<Next: Send + 'static, E>(
    self,
    partial: impl Fn(Out) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Source<Next, Mat>
  where
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(CollectWhileStage::new(move |element| partial(element).map_err(StreamError::from_error)))
  }

  /// Drops the first `count` elements, none for a count of zero or less (`drop`, `Flow.scala:2344`).
  #[must_use]
  pub fn drop(self, count: i64) -> Self {
    self.via_stage(DropStage::new(count))
  }

  /// Emits the first `count` elements, and completes together with the last of them (`take`,
  /// `Flow.scala:2380`).
  ///
  /// For a count of zero or less it completes at the first demand, without asking its upstream.
  #[must_use]
  pub fn take(self, count: i64) -> Self {
    self.via_stage(TakeStage::new(count))
  }

  /// Pairs each element with its index, which starts at zero in each materialization (`zipWithIndex`,
  /// `Flow.scala:3389`).
  #[must_use]
  pub fn zip_with_index(self) -> Source<(Out, i64), Mat> {
    self.via_stage(ZipWithIndexStage::new())
  }

  /// Emits `segment_size` elements of this source, then as many of each of `those` in turn, and starts
  /// again (`Source.interleaveAll`, `Flow.scala:3470-3483`).
  ///
  /// An input that completes loses its turn. The stream completes with its last input, or with its first
  /// one if `eager_close`, and fails with any of them. Without `those` this source stays as it is,
  /// whatever `segment_size` is.
  ///
  /// # Errors
  ///
  /// Returns a [`JunctionConfigError`] if there are `those` and `segment_size` is zero, or if a number
  /// exceeds `u32::MAX`.
  pub fn interleave_all<Mat2: Send + 'static>(
    self,
    those: Vec<Source<Out, Mat2>>,
    segment_size: usize,
    eager_close: bool,
  ) -> Result<Self, JunctionConfigError> {
    if those.is_empty() {
      return Ok(self);
    }
    Ok(self.via(Flow::interleaving(those, segment_size, eager_close)?))
  }

  /// Combines each new element of this source or of `that` with the latest element of the other one
  /// (`zipLatestWith`, `Flow.scala:3341-3363`).
  ///
  /// Nothing is emitted before both have given an element. The stream completes with either of them if
  /// `eager_complete`, which is the default of Pekko, and otherwise with the last one. It also completes
  /// when one of them completes without an element. It fails with either of them, and when `combine`
  /// panics, whatever the supervision strategy is.
  #[must_use]
  pub fn zip_latest_with<Out2, Out3, Mat2>(
    self,
    that: Source<Out2, Mat2>,
    eager_complete: bool,
    combine: impl Fn(Out, Out2) -> Out3 + Send + Sync + 'static,
  ) -> Source<Out3, Mat>
  where
    Out: Clone,
    Out2: Clone + Send + 'static,
    Out3: Send + 'static,
    Mat2: Send + 'static,
  {
    self.zip_latest_with_mat(that, eager_complete, combine, Keep::left)
  }

  /// Like [`zip_latest_with`](Self::zip_latest_with), with a `combine` that may return an error, which fails
  /// the stream like a panic.
  #[must_use]
  pub fn try_zip_latest_with<Out2, Out3, Mat2, E>(
    self,
    that: Source<Out2, Mat2>,
    eager_complete: bool,
    combine: impl Fn(Out, Out2) -> Result<Out3, E> + Send + Sync + 'static,
  ) -> Source<Out3, Mat>
  where
    Out: Clone,
    Out2: Clone + Send + 'static,
    Out3: Send + 'static,
    Mat2: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    let junction = ZipLatestWith::try_new(move |(left, right)| combine(left, right), eager_complete);
    self.via(Flow::zipping_latest(junction, that))
  }

  /// Like [`zip_latest_with`](Self::zip_latest_with), and combines both materialized values with `mat`
  /// (`zipLatestWithMat`, `Flow.scala:4239-4254`).
  #[must_use]
  pub fn zip_latest_with_mat<Out2, Out3, Mat2, Mat3>(
    self,
    that: Source<Out2, Mat2>,
    eager_complete: bool,
    combine: impl Fn(Out, Out2) -> Out3 + Send + Sync + 'static,
    mat: impl Fn(Mat, Mat2) -> Mat3 + Send + Sync + 'static,
  ) -> Source<Out3, Mat3>
  where
    Out: Clone,
    Out2: Clone + Send + 'static,
    Out3: Send + 'static,
    Mat2: Send + 'static,
    Mat3: Send + 'static,
  {
    let junction = ZipLatestWith::new(move |(left, right)| combine(left, right), eager_complete);
    self.via_mat(Flow::zipping_latest(junction, that), mat)
  }

  /// Demultiplexes the incoming stream into separate substreams, one per computed key
  /// (`FlowOps.groupBy`, `Flow.scala:2722-2751`).
  ///
  /// At most `max_substreams` distinct keys may be opened (counting closed keys unless
  /// `allow_closed_substream_recreation` is `true`). A panic of `f` goes through the supervision
  /// strategy.
  #[must_use]
  pub fn group_by<K: Ord + Clone + Send + 'static>(
    self,
    max_substreams: usize,
    f: impl Fn(&Out) -> K + Send + Sync + 'static,
    allow_closed_substream_recreation: bool,
  ) -> SubFlow<Source<SubSource<Out>, Mat>, Out, Out> {
    let stage = GroupByStage::new(max_substreams, move |elem| Ok(f(elem)))
      .with_allow_closed_substream_recreation(allow_closed_substream_recreation);
    SubFlow::new(self.via_stage(stage))
  }

  /// Like [`group_by`](Self::group_by), supervising an `Err` of `f` as a thrown exception.
  #[must_use]
  pub fn try_group_by<K: Ord + Clone + Send + 'static, E: Error + Send + Sync + 'static>(
    self,
    max_substreams: usize,
    f: impl Fn(&Out) -> Result<K, E> + Send + Sync + 'static,
    allow_closed_substream_recreation: bool,
  ) -> SubFlow<Source<SubSource<Out>, Mat>, Out, Out> {
    let stage = GroupByStage::new(max_substreams, move |elem| f(elem).map_err(StreamError::from_error))
      .with_allow_closed_substream_recreation(allow_closed_substream_recreation);
    SubFlow::new(self.via_stage(stage))
  }

  /// Like [`group_by`](Self::group_by), where `None` stands for Pekko's `null` key and fails with
  /// [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) (`StreamOfStreams.scala:474`).
  #[must_use]
  pub fn group_by_optional<K: Ord + Clone + Send + 'static>(
    self,
    max_substreams: usize,
    f: impl Fn(&Out) -> Option<K> + Send + Sync + 'static,
    allow_closed_substream_recreation: bool,
  ) -> SubFlow<Source<SubSource<Out>, Mat>, Out, Out> {
    let stage = GroupByStage::new_optional(max_substreams, f)
      .with_allow_closed_substream_recreation(allow_closed_substream_recreation);
    SubFlow::new(self.via_stage(stage))
  }

  /// Sends the elements to `sink` too (`wireTap`, `Flow.scala:4032-4040`).
  ///
  /// Each element goes on first and to `sink` after that. A slow `sink` does not hold this source back: it misses
  /// elements, all but the last one. The end of `sink` does not end this source. The materialized value of `sink` is
  /// discarded.
  #[must_use]
  pub fn wire_tap<Mat2: Send + 'static>(self, sink: Sink<Out, Mat2>) -> Self
  where
    Out: Clone,
  {
    self.via(Flow::tapped_by(sink))
  }

  /// Calls `f` for each element that has gone on, by a [`wire_tap`](Self::wire_tap) to
  /// [`Sink::foreach`] (`wireTap(f)`, `Flow.scala:1139-1140`).
  ///
  /// The supervision strategy decides about a panic of `f`: with `Stop` it is not called again, and with `Resume`
  /// and `Restart` it is. This source goes on in each case.
  #[must_use]
  pub fn wire_tap_foreach(self, f: impl Fn(Out) + Send + Sync + 'static) -> Self
  where
    Out: Clone,
  {
    self.wire_tap(Sink::foreach(f)).named("wireTap")
  }

  /// Like [`wire_tap_foreach`](Self::wire_tap_foreach), with a function that may fail. The supervision strategy
  /// decides about its error as about a panic, also where a panic cannot be caught.
  #[must_use]
  pub fn try_wire_tap_foreach<E: Error + Send + Sync + 'static>(
    self,
    f: impl Fn(Out) -> Result<(), E> + Send + Sync + 'static,
  ) -> Self
  where
    Out: Clone,
  {
    self.wire_tap(Sink::try_foreach(f)).named("wireTap")
  }

  /// Emits the elements of `those`, one source after the other, once this source has completed
  /// (`Source.concatAllLazy`, `Flow.scala:3718-3719`).
  ///
  /// It does what [`Flow::concat_all_lazy`] does.
  #[must_use]
  pub fn concat_all_lazy<Mat2: Send + 'static>(self, those: impl IntoIterator<Item = Source<Out, Mat2>>) -> Self {
    match Flow::followed_by(those) {
      | Some(concat) => self.via(concat),
      | None => self,
    }
  }

  /// Logs each element, completion, failure, and cancellation (`Source.log`).
  #[must_use]
  pub fn log(self, name: impl Into<String>) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogStage::new(name))
  }

  /// Logs each element using a custom value extractor (`Source.log(name, extract)`).
  #[must_use]
  pub fn log_with_extract<U: fmt::Display>(
    self,
    name: impl Into<String>,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
  ) -> Self {
    self.via_stage(LogStage::with_extract(name, extract))
  }

  /// Logs each element using a custom [`LogPublisher`] (`Source.log(name)(log)`).
  #[must_use]
  pub fn log_with_adapter(self, name: impl Into<String>, adapter: LogPublisher) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogStage::new(name).with_adapter(adapter))
  }

  /// Logs each element using a custom extractor and [`LogPublisher`].
  #[must_use]
  pub fn log_with_extract_and_adapter<U: fmt::Display>(
    self,
    name: impl Into<String>,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
    adapter: LogPublisher,
  ) -> Self {
    self.via_stage(LogStage::with_extract(name, extract).with_adapter(adapter))
  }

  /// Logs each element with a [`LogMarker`], plus completion, failure, and cancellation
  /// (`Source.logWithMarker`).
  #[must_use]
  pub fn log_with_marker(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
  ) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogWithMarkerStage::new(name, marker))
  }

  /// Logs each element with a [`LogMarker`] and custom value extractor
  /// (`Source.logWithMarker(name, marker, extract)`).
  #[must_use]
  pub fn log_with_marker_and_extract<U: fmt::Display>(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
  ) -> Self {
    self.via_stage(LogWithMarkerStage::with_extract(name, marker, extract))
  }

  /// Logs each element with a [`LogMarker`] using a custom [`LogMarkerAdapter`]
  /// (`Source.logWithMarker(name, marker)(log)`).
  #[must_use]
  pub fn log_with_marker_and_adapter(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogWithMarkerStage::new(name, marker).with_adapter(adapter))
  }

  /// Logs each element with a [`LogMarker`], custom extractor, and [`LogMarkerAdapter`].
  #[must_use]
  pub fn log_with_marker_and_extract_and_adapter<U: fmt::Display>(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> Self {
    self.via_stage(LogWithMarkerStage::with_extract(name, marker, extract).with_adapter(adapter))
  }
}

impl<T: Send + 'static, M: Send + 'static, Mat: Send + 'static> Source<Source<T, M>, Mat> {
  /// Emits the elements of each source before it takes the next one (`flatten`, `Flow.scala:2846`).
  ///
  /// This is [`flat_map_concat`](Self::flat_map_concat) with the identity.
  #[must_use]
  pub fn flatten(self) -> Source<T, Mat> {
    self.flat_map_concat(|source| source)
  }
}
