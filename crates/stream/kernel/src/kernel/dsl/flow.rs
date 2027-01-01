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

//! Reusable stream `Flow` blueprint supporting `from_materializer`, attributes, and async
//! boundaries (`Flow.scala:529`).

use alloc::{string::String, vec::Vec};
use core::{error::Error, fmt, num::NonZeroUsize};

use fraktor_actor_kernel::kernel::actor::logging::{marker::LogMarkerAdapter, LogMarker, LogPublisher};
use fraktor_stream_domain::traversal::{ViaIdentity, ViaStrategy};

use super::{
  setup_stage::{SetupStage, SETUP},
  Sink, Source, SubFlow,
};
use crate::kernel::{
  attributes::Attributes,
  error::{NeverMaterializedError, StreamError},
  graph_ops::{
    junction::{Concat, Interleave, JunctionConfigError, WireTap},
    zip_unzip::latest_with::ZipLatestWith,
    GraphFlow, GraphFragment,
  },
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::SinkValue,
    collect::{CollectFirstStage, CollectWhileStage},
    concat::{FailedConcat, IterableConcat, PresentedSource, SingleConcat},
    filter::FilterStage,
    flatten::{FlattenStage, MapConcatStage},
    ops::{CollectStage, DropStage, TakeStage},
    stateful_map_concat::{StatefulMapConcatAccumulator, StatefulMapConcatStage},
    windowing::LimitWeightedStage,
    zip_with_index::ZipWithIndexStage,
    LogStage, LogWithMarkerStage, MapStage, TakeWhileStage, TypedFlowStage,
  },
  shape::{FlowShape, Inlet, Outlet},
  substream::{prefix_and_tail::FlatMapPrefixStage, sink::SubSink, source::SubSource, GroupByStage},
  traversal::{Keep, NotUsed},
};

#[cfg(test)]
#[path = "flow_test.rs"]
mod tests;

/// A reusable stream transformation blueprint from `In` to `Out` that materializes `Mat`.
pub struct Flow<In, Out, Mat> {
  graph: GraphFlow<In, Out, Mat>,
}

impl<In, Out, Mat> Clone for Flow<In, Out, Mat> {
  fn clone(&self) -> Self {
    Self { graph: self.graph.clone() }
  }
}

impl<In: Send + 'static, Out: Send + 'static> Flow<In, Out, NotUsed> {
  /// Creates a `Flow` that applies `f` to each element (`Flow.fromFunction`, `Flow.scala:459`).
  #[must_use]
  pub fn from_function(f: impl Fn(In) -> Out + Send + Sync + 'static) -> Self {
    Self { graph: GraphFlow::from_fn(f) }
  }
}

impl<In: Send + 'static, Out: Send + 'static, Mat: Send + 'static> Flow<In, Out, Mat> {
  /// Wraps a graph with one open inlet and one open outlet, and its attributes (`Flow.fromGraph`,
  /// `Flow.scala:514`).
  #[must_use]
  pub const fn from_graph(graph: GraphFlow<In, Out, Mat>) -> Self {
    Self { graph }
  }

  /// Creates a flow that sends its input to `sink` and takes its output from `source`, which stay
  /// independent of each other (`Flow.fromSinkAndSourceMat`, `Flow.scala:584-588`).
  #[must_use]
  pub fn from_sink_and_source_mat<Mat1: Send + 'static, Mat2: Send + 'static>(
    sink: Sink<In, Mat1>,
    source: Source<Out, Mat2>,
    combine: impl Fn(Mat1, Mat2) -> Mat + Send + Sync + 'static,
  ) -> Self {
    Self::from_graph(GraphFragment::new(move |builder| {
      let (inlet, left) = sink.graph().add_to(builder)?;
      let (outlet, right) = source.graph().add_to(builder)?;
      Ok((FlowShape::new(inlet, outlet), builder.combine(left, right, combine)?))
    }))
  }

  /// Defers flow creation until the stream starts, exposing the materializer and the
  /// [`Attributes`] of this flow (`Flow.fromMaterializer`, `Flow.scala:529`).
  ///
  /// The materialized value completes with the one of the created flow, or with the error of `factory`,
  /// which also fails the stream.
  #[must_use]
  pub fn from_materializer(
    factory: impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + Send + Sync + 'static,
  ) -> Flow<In, Out, SinkValue<Mat>> {
    let stage = SetupStage::new(
      1,
      |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      "SetupFlowStage",
      move |materializer, attributes, elements: SubSource<In>, results: SubSink<Out>| {
        let flow = factory(materializer, attributes)?;
        Ok(Source::from_stage("subSource", elements).via_mat(flow, Keep::right).to(Sink::from_stage(results)))
      },
    );
    Flow { graph: GraphFragment::from_stage(stage).named(SETUP) }
  }

  /// Calls `create` when the first element arrives, and runs the created flow from that element on
  /// (`Flow.lazyFlow`, `Flow.scala:729-774`).
  ///
  /// The created flow is fused into the island of this stage. The materialized value completes with the one
  /// of the created flow. It fails with [`NeverMaterializedError`](crate::kernel::error::NeverMaterializedError)
  /// when the upstream ends without an element, or when `create` panics, which also fails the stream.
  #[must_use]
  pub fn lazy_flow(create: impl Fn() -> Self + Send + Sync + 'static) -> Flow<In, Out, SinkValue<Mat>>
  where
    In: Clone + Sync,
  {
    let stage = FlatMapPrefixStage::flattening(1, move |prefix: Vec<In>| {
      let Some(first) = prefix.into_iter().next() else {
        // The upstream has ended, so nothing passes here.
        let ended = MapStage::try_new(|_: In| Err::<Out, _>(StreamError::from_message("lazyFlow has no flow")));
        let flow = Flow::from_graph(GraphFlow::from_flow_stage(ended));
        return Ok(flow.map_materialized_value(|_| Err(StreamError::from_error(NeverMaterializedError::new(None)))));
      };
      let flow = StreamError::catching(&create)?;
      Ok(Flow::prepend(Source::single(first)).via_mat(flow, Keep::right).map_materialized_value(Ok))
    });
    Flow { graph: GraphFlow::from_flow_stage(stage) }
  }

  /// Ends this flow with `sink` and combines both materialized values (`Flow.toMat`).
  ///
  /// [`GraphFlow::identity`] adds no stage in front of `sink` (`Flow.scala:157-160`).
  #[must_use]
  pub fn to_mat<Mat2: Send + 'static, Mat3: Send + 'static>(
    self,
    sink: Sink<Out, Mat2>,
    combine: impl Fn(Mat, Mat2) -> Mat3 + Send + Sync + 'static,
  ) -> Sink<In, Mat3> {
    let keep = Keep::kind_of::<Mat, Mat2>(&combine);
    match ViaIdentity::flow(self.graph.identity_value().is_some(), false, keep) {
      | ViaStrategy::ReturnRight => {
        if let Some(sink) = sink.graph().same_as() {
          return Sink::from_graph(sink);
        }
      },
      | ViaStrategy::MapRight => {
        if let (Some(not_used), Some(sink)) = (self.graph.identity_value(), sink.graph().same_as::<_, Mat2>()) {
          return Sink::from_graph(sink.map_materialized_value(move |mat| combine(not_used(), mat)));
        }
      },
      | ViaStrategy::ReturnLeft | ViaStrategy::MapLeft | ViaStrategy::Compose => {},
    }
    Sink::from_graph(GraphFragment::new(move |builder| {
      let (flow, left) = self.graph.add_to(builder)?;
      let (inlet, right) = sink.graph().add_to(builder)?;
      builder.connect(flow.outlet(), inlet)?;
      let value = builder.combine(left, right, combine)?;
      Ok((flow.inlet(), value))
    }))
  }

  /// Appends `next` and keeps the materialized value of this flow (`Flow.via`).
  ///
  /// Returns this flow itself if `next` is [`GraphFlow::identity`] and this flow is not.
  #[must_use]
  pub fn via<Next: Send + 'static, Mat2: Send + 'static>(self, next: Flow<Out, Next, Mat2>) -> Flow<In, Next, Mat> {
    self.via_mat(next, Keep::left)
  }

  /// Appends `next` and combines both materialized values (`Flow.viaMat`).
  ///
  /// [`GraphFlow::identity`] on either side adds no stage (`Flow.scala:85-115`).
  #[must_use]
  pub fn via_mat<Next: Send + 'static, Mat2: Send + 'static, Mat3: Send + 'static>(
    self,
    next: Flow<Out, Next, Mat2>,
    combine: impl Fn(Mat, Mat2) -> Mat3 + Send + Sync + 'static,
  ) -> Flow<In, Next, Mat3> {
    Flow { graph: self.graph.via_mat(next.graph, combine) }
  }

  /// Appends a [`TypedFlowStage`] and keeps the materialized value of this flow.
  #[must_use]
  pub fn via_stage<S: TypedFlowStage<In = Out>>(self, stage: S) -> Flow<In, S::Out, Mat>
  where
    S::Out: Send + 'static,
  {
    self.via(Flow::from_graph(GraphFlow::from_flow_stage(stage)))
  }

  /// Emits elements while `p` holds and completes at the first one that it refuses, which is emitted
  /// as well if `inclusive` (`Flow.takeWhile`, `Flow.scala:1689-1731`).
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
  /// (`Flow.takeUntil`, `Flow.scala:1708`).
  #[must_use]
  pub fn take_until(self, p: impl Fn(&Out) -> bool + Send + Sync + 'static) -> Self {
    self.take_while(move |element| !p(element), true)
  }

  /// Emits every element of the collection that `f` makes of an element, one per demand (`Flow.mapConcat`,
  /// `Flow.scala:1159`).
  ///
  /// A panic of `f` or of its iterator goes to the supervision strategy.
  #[must_use]
  pub fn map_concat<T: Send + 'static, It>(self, f: impl Fn(Out) -> It + Send + Sync + 'static) -> Flow<In, T, Mat>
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
  ) -> Flow<In, T, Mat>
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
  ) -> Flow<In, T, Mat> {
    self.via_stage(MapStage::new(f)).via_stage(FlattenStage::merge(NonZeroUsize::MIN))
  }

  /// Like [`flat_map_concat`](Self::flat_map_concat); an `Err` of `f` goes to the supervision strategy as a
  /// thrown exception does.
  #[must_use]
  pub fn try_flat_map_concat<T: Send + 'static, M: Send + 'static, E>(
    self,
    f: impl Fn(Out) -> Result<Source<T, M>, E> + Send + Sync + 'static,
  ) -> Flow<In, T, Mat>
  where
    E: Error + Send + Sync + 'static,
  {
    self.via_stage(MapStage::try_new(f)).via_stage(FlattenStage::merge(NonZeroUsize::MIN))
  }

  /// Fails with [`StreamLimitReachedError`](crate::kernel::error::StreamLimitReachedError) when more than
  /// `max` elements arrive (`Flow.limit`, `Flow.scala:1927`).
  ///
  /// The elements within the limit are emitted first. With a negative `max` the first element fails the
  /// stream.
  #[must_use]
  pub fn limit(self, max: i64) -> Flow<In, Out, Mat> {
    self.limit_weighted(max, |_| 1)
  }

  /// Fails with [`StreamLimitReachedError`](crate::kernel::error::StreamLimitReachedError) when the costs
  /// `cost(element)` add up to more than `max` (`Flow.limitWeighted`, `Flow.scala:1953`).
  ///
  /// A panic of `cost` goes to the supervision strategy, which has no say in the limit.
  #[must_use]
  pub fn limit_weighted(self, max: i64, cost: impl Fn(&Out) -> i64 + Send + Sync + 'static) -> Flow<In, Out, Mat> {
    self.via_stage(LimitWeightedStage::new(max, cost))
  }

  /// Like [`limit_weighted`](Self::limit_weighted); an `Err` of `cost` goes to the supervision strategy as
  /// a thrown exception does.
  #[must_use]
  pub fn try_limit_weighted<E>(
    self,
    max: i64,
    cost: impl Fn(&Out) -> Result<i64, E> + Send + Sync + 'static,
  ) -> Flow<In, Out, Mat>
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
  ) -> Flow<In, Next, Mat> {
    self.via_stage(CollectStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect`](Self::collect), with a function that may fail. The supervision strategy decides about
  /// its error as about a panic, also where a panic cannot be caught.
  #[must_use]
  pub fn try_collect<Next: Send + 'static, E>(
    self,
    partial: impl Fn(Out) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Flow<In, Next, Mat>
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
  ) -> Flow<In, Next, Mat> {
    self.via_stage(CollectFirstStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect_first`](Self::collect_first), with a function that may fail. The supervision strategy decides
  /// about its error as about a panic, also where a panic cannot be caught.
  #[must_use]
  pub fn try_collect_first<Next: Send + 'static, E>(
    self,
    partial: impl Fn(Out) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Flow<In, Next, Mat>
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
  ) -> Flow<In, Next, Mat> {
    self.via_stage(CollectWhileStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect_while`](Self::collect_while), with a function that may fail. The supervision strategy decides
  /// about its error as about a panic, also where a panic cannot be caught.
  #[must_use]
  pub fn try_collect_while<Next: Send + 'static, E>(
    self,
    partial: impl Fn(Out) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Flow<In, Next, Mat>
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
  pub fn zip_with_index(self) -> Flow<In, (Out, i64), Mat> {
    self.via_stage(ZipWithIndexStage::new())
  }

  /// Turns each element into any number of elements with a state of its own (`Flow.statefulMapConcat`,
  /// `Flow.scala:1299`): `create` returns a function with fresh state for every materialization.
  ///
  /// A panic of the function is supervised: `Resume` drops the element, and `Restart` also calls `create`
  /// again.
  #[must_use]
  pub fn stateful_map_concat<Next, F, I>(self, create: impl Fn() -> F + Send + Sync + 'static) -> Flow<In, Next, Mat>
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
  ) -> Flow<In, Next, Mat>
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
  pub fn stateful_map_concat_with<Next, A>(self, factory: impl Fn() -> A + Send + Sync + 'static) -> Flow<In, Next, Mat>
  where
    Next: Send + 'static,
    A: StatefulMapConcatAccumulator<Out, Next> + 'static,
  {
    self.via_stage(StatefulMapConcatStage::with_accumulator(factory))
  }

  /// Emits `segment_size` elements of this flow, then as many of each of `those` in turn, and starts
  /// again (`Flow.interleaveAll`, `Flow.scala:3470-3483`).
  ///
  /// An input that completes loses its turn. The stream completes with its last input, or with its first
  /// one if `eager_close`, and fails with any of them. Without `those` this flow stays as it is, whatever
  /// `segment_size` is.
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

  /// Combines each new element of this flow or of `that` with the latest element of the other one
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
  ) -> Flow<In, Out3, Mat>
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
  ) -> Flow<In, Out3, Mat>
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
  ) -> Flow<In, Out3, Mat3>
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
  ) -> SubFlow<Flow<In, SubSource<Out>, Mat>, Out, Out> {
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
  ) -> SubFlow<Flow<In, SubSource<Out>, Mat>, Out, Out> {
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
  ) -> SubFlow<Flow<In, SubSource<Out>, Mat>, Out, Out> {
    let stage = GroupByStage::new_optional(max_substreams, f)
      .with_allow_closed_substream_recreation(allow_closed_substream_recreation);
    SubFlow::new(self.via_stage(stage))
  }

  /// Sends the elements to `sink` too (`wireTap`, `Flow.scala:4032-4040`).
  ///
  /// Each element goes on first and to `sink` after that. A slow `sink` does not hold this flow back: it misses
  /// elements, all but the last one. The end of `sink` does not end this flow. The materialized value of `sink` is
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
  /// and `Restart` it is. This flow goes on in each case.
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

  /// Emits the elements of `those`, one source after the other, once this flow has completed
  /// (`Flow.concatAllLazy`, `Flow.scala:3718-3719`).
  ///
  /// All of `those` start together with this flow, and each one gets its first demand when its turn comes,
  /// so only a source that is lazy itself (`Source.lazySource`) is created then. A failure of any source
  /// fails the stream at once. The materialized values of `those` are discarded.
  ///
  /// If there is only one source and it is [`Source::single`], [`Source::from_vec`] or [`Source::failed`], it is
  /// not run: this flow emits its elements itself when it has completed, or fails when it starts.
  ///
  /// Sources with different materialized values get one type by [`Source::map_materialized_value`].
  #[must_use]
  pub fn concat_all_lazy<Mat2: Send + 'static>(self, those: impl IntoIterator<Item = Source<Out, Mat2>>) -> Self {
    match Flow::followed_by(those) {
      | Some(concat) => self.via(concat),
      | None => self,
    }
  }

  /// Transforms the materialized value of this flow (`Flow.mapMaterializedValue`).
  #[must_use]
  pub fn map_materialized_value<Mat2: Send + 'static>(
    self,
    map: impl Fn(Mat) -> Mat2 + Send + Sync + 'static,
  ) -> Flow<In, Out, Mat2> {
    Flow { graph: self.graph.map_materialized_value(map) }
  }

  /// Returns this flow's own [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    self.graph.attributes()
  }

  /// Replaces this flow's attributes (`Flow.withAttributes`).
  #[must_use]
  pub fn with_attributes(self, attributes: Attributes) -> Self {
    Self { graph: self.graph.with_attributes(attributes) }
  }

  /// Combines `attributes` onto this flow (`Flow.addAttributes`).
  #[must_use]
  pub fn add_attributes(self, attributes: Attributes) -> Self {
    Self { graph: self.graph.add_attributes(attributes) }
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`Flow.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Runs this flow in an island of its own, on an actor of its own (`Flow.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Returns the graph of this flow, to import it into a
  /// [`GraphDsl`](crate::kernel::graph_ops::GraphDsl) (`Flow` is a `Graph[FlowShape]`).
  #[must_use]
  pub const fn graph(&self) -> &GraphFlow<In, Out, Mat> {
    &self.graph
  }

  pub(crate) fn into_graph(self) -> GraphFlow<In, Out, Mat> {
    self.graph
  }

  /// `zipLatestWithGraph` (`Flow.scala:3369-3376`): `that` takes the second inlet of `junction` and gives the
  /// materialized value.
  pub(crate) fn zipping_latest<That: Clone + Send + 'static>(
    junction: ZipLatestWith<(In, That), Out>,
    that: Source<That, Mat>,
  ) -> Self
  where
    In: Clone,
  {
    let graph = GraphFragment::new(move |builder| {
      let (outlet, value) = that.graph().add_to(builder)?;
      let zip = builder.add(junction);
      let (first, second) = zip.inlets();
      builder.connect(outlet, second)?;
      Ok((FlowShape::new(first, zip.out()), value))
    });
    Self { graph }
  }
}

impl<In: Send + 'static, T: Send + 'static, M: Send + 'static, Mat: Send + 'static> Flow<In, Source<T, M>, Mat> {
  /// Emits the elements of each source before it takes the next one (`flatten`, `Flow.scala:2846`).
  ///
  /// This is [`flat_map_concat`](Self::flat_map_concat) with the identity.
  #[must_use]
  pub fn flatten(self) -> Flow<In, T, Mat> {
    self.flat_map_concat(|source| source)
  }
}

impl<T: Send + 'static> Flow<T, T, NotUsed> {
  /// The operator of `filter` with its name (`Stages.scala:37`).
  pub(crate) fn filtering(stage: FilterStage<T>) -> Self {
    Self::from_graph(GraphFlow::from_flow_stage(stage)).named("filter")
  }

  /// The operator of `filterNot`, a flow with a name of its own around `filter` (`Flow.scala:1594-1595`).
  pub(crate) fn filtering_not(stage: FilterStage<T>) -> Self {
    let filter = Self::filtering(stage);
    Self::from_graph(GraphFragment::new(move |builder| filter.graph.add_to(builder))).named("filterNot")
  }

  /// Emits the elements of `source` before the ones of the upstream (`Flow.prepend`, `Flow.scala:3803`).
  ///
  /// The upstream gets one element of demand while `source` still runs, because `Concat` detaches its inputs.
  #[must_use]
  pub fn prepend<Mat2: Send + 'static>(source: Source<T, Mat2>) -> Self {
    let source = source.into_graph();
    Self {
      graph: GraphFragment::new(move |builder| {
        let (first, value) = source.add_to(builder)?;
        builder.discard(value)?;
        let concat = builder.add_with_detached_inputs::<T, T, Concat<T>>(Concat::pair())?;
        builder.connect(first, concat.inlets()[0])?;
        let unused = builder.not_used();
        Ok((FlowShape::new(concat.inlets()[1], concat.outlet()), unused))
      }),
    }
  }

  /// The graph of `wireTap`, whose junction feeds `sink` with its second outlet (`wireTapGraph`,
  /// `Flow.scala:4034-4040`).
  pub(super) fn tapped_by<Mat2: Send + 'static>(sink: Sink<T, Mat2>) -> Self
  where
    T: Clone,
  {
    let graph = GraphFragment::new(move |builder| {
      let (inlet, value) = sink.graph().add_to(builder)?;
      builder.discard(value)?;
      let tap = builder.add(WireTap::<T>::new());
      builder.connect(tap.outlets()[1], inlet)?;
      Ok((FlowShape::new(tap.inlet(), tap.outlets()[0]), builder.not_used()))
    });
    Self { graph }
  }

  /// Interleaves the upstream with `those`, which take the inlets behind it.
  pub(super) fn interleaving<Mat2: Send + 'static>(
    those: Vec<Source<T, Mat2>>,
    segment_size: usize,
    eager_close: bool,
  ) -> Result<Self, JunctionConfigError> {
    let stage = Interleave::<T>::new(those.len() + 1, segment_size, eager_close)?;
    let graph = GraphFragment::new(move |builder| {
      let interleave = builder.add_with_detached_inputs(stage)?;
      for (that, inlet) in those.iter().zip(&interleave.inlets()[1..]) {
        let (outlet, value) = that.graph().add_to(builder)?;
        builder.discard(value)?;
        builder.connect(outlet, *inlet)?;
      }
      let unused = builder.not_used();
      Ok((FlowShape::new(interleave.in_port(0), interleave.outlet()), unused))
    });
    Ok(Self { graph })
  }

  /// Passes the upstream on and then the elements of `those`, whose inputs are not detached
  /// (`internalConcatAll`, `Flow.scala:3768-3781`). `None` if there is nothing to add.
  pub(crate) fn followed_by<Mat2: Send + 'static>(those: impl IntoIterator<Item = Source<T, Mat2>>) -> Option<Self> {
    let mut those: Vec<_> = those.into_iter().collect();
    let graph = match those.len() {
      | 0 => return None,
      | 1 => Self::followed_by_one(those.remove(0))?,
      | later => GraphFragment::new(move |builder| {
        let concat = builder.add(Concat::<T>::before(later));
        for (source, inlet) in those.iter().zip(&concat.inlets()[1..]) {
          let (outlet, value) = source.graph().add_to(builder)?;
          builder.discard(value)?;
          builder.connect(outlet, *inlet)?;
        }
        Ok((FlowShape::new(concat.inlets()[0], concat.outlet()), builder.not_used()))
      }),
    };
    Some(Self { graph })
  }

  /// The graph that appends `that`, or `None` for the empty source (`internalConcat` with
  /// `detached = false`, `Flow.scala:3721-3763`).
  ///
  /// A source whose elements are known already becomes one stage with the attributes of the source. Any other
  /// source runs in front of a junction.
  fn followed_by_one<Mat2: Send + 'static>(that: Source<T, Mat2>) -> Option<GraphFlow<T, T, NotUsed>> {
    if that.graph().is_empty_source() {
      return None;
    }
    let stage = match that.presented() {
      | Some(PresentedSource::Single(element)) => GraphFlow::from_flow_stage(SingleConcat::new(element)),
      | Some(PresentedSource::Iterable(elements)) => GraphFlow::from_flow_stage(IterableConcat::new(elements)),
      | Some(PresentedSource::Failed(failure)) => GraphFlow::from_flow_stage(FailedConcat::new(failure)),
      | None => return Some(Self::joined_with(that.into_graph())),
    };
    Some(stage.add_attributes(that.attributes().clone()))
  }

  /// The graph of `concatGraph`, which has `that` before the junction (`Flow.scala:3660-3667`).
  fn joined_with<Mat2: Send + 'static>(that: GraphFragment<Outlet<T>, Mat2>) -> GraphFlow<T, T, NotUsed> {
    GraphFragment::new(move |builder| {
      let (outlet, value) = that.add_to(builder)?;
      builder.discard(value)?;
      let concat = builder.add(Concat::<T>::pair());
      builder.connect(outlet, concat.inlets()[1])?;
      Ok((FlowShape::new(concat.inlets()[0], concat.outlet()), builder.not_used()))
    })
  }

  /// Creates a reusable `log` stage logging each element via [`fmt::Display`] (`Flow.log`).
  #[must_use]
  pub fn log(name: impl Into<String>) -> LogStage<T>
  where
    T: fmt::Display,
  {
    LogStage::new(name)
  }

  /// Creates a reusable `log` stage with a custom value extractor (`Flow.log(name, extract)`).
  #[must_use]
  pub fn log_with_extract<U: fmt::Display>(
    name: impl Into<String>,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
  ) -> LogStage<T> {
    LogStage::with_extract(name, extract)
  }

  /// Creates a reusable `log` stage with a custom [`LogPublisher`] (`Flow.log(name)(log)`).
  #[must_use]
  pub fn log_with_adapter(name: impl Into<String>, adapter: LogPublisher) -> LogStage<T>
  where
    T: fmt::Display,
  {
    LogStage::new(name).with_adapter(adapter)
  }

  /// Creates a reusable `log` stage with both a custom extractor and a custom [`LogPublisher`].
  #[must_use]
  pub fn log_with_extract_and_adapter<U: fmt::Display>(
    name: impl Into<String>,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
    adapter: LogPublisher,
  ) -> LogStage<T> {
    LogStage::with_extract(name, extract).with_adapter(adapter)
  }

  /// Creates a reusable `logWithMarker` stage logging each element via [`fmt::Display`]
  /// (`Flow.logWithMarker`).
  #[must_use]
  pub fn log_with_marker(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
  ) -> LogWithMarkerStage<T>
  where
    T: fmt::Display,
  {
    LogWithMarkerStage::new(name, marker)
  }

  /// Creates a reusable `logWithMarker` stage with a custom value extractor
  /// (`Flow.logWithMarker(name, marker, extract)`).
  #[must_use]
  pub fn log_with_marker_and_extract<U: fmt::Display>(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
  ) -> LogWithMarkerStage<T> {
    LogWithMarkerStage::with_extract(name, marker, extract)
  }

  /// Creates a reusable `logWithMarker` stage with a custom [`LogMarkerAdapter`]
  /// (`Flow.logWithMarker(name, marker)(log)`).
  #[must_use]
  pub fn log_with_marker_and_adapter(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> LogWithMarkerStage<T>
  where
    T: fmt::Display,
  {
    LogWithMarkerStage::new(name, marker).with_adapter(adapter)
  }

  /// Creates a reusable `logWithMarker` stage with a custom extractor and [`LogMarkerAdapter`].
  #[must_use]
  pub fn log_with_marker_and_extract_and_adapter<U: fmt::Display>(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> LogWithMarkerStage<T> {
    LogWithMarkerStage::with_extract(name, marker, extract).with_adapter(adapter)
  }
}
