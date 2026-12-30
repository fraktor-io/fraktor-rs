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

//! Chained port operations of `~>` (`Graph.scala:1930-1960`).

use core::{error::Error, num::NonZeroUsize};

use fraktor_stream_domain::graph_ops::GraphWiringError;

use super::{zip_unzip::latest_with::ZipLatestWith, GraphDsl, GraphFlow, TypedFlow};
use crate::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source, SubFlow},
  error::StreamError,
  operators::{
    collect::{CollectFirstStage, CollectWhileStage},
    flatten::{FlattenStage, MapConcatStage},
    ops::{CollectStage, DropStage, TakeStage},
    stateful_map_concat::StatefulMapConcatStage,
    windowing::LimitWeightedStage,
    zip_with_index::ZipWithIndexStage,
    MapStage, TakeWhileStage, TypedFlowStage,
  },
  shape::{FlowShape, Inlet, Outlet, UniformFanInShape},
  substream::{source::SubSource, GroupByStage},
  traversal::NotUsed,
};

/// Pending wiring that starts at an outlet, created by [`GraphDsl::from`].
pub struct PortOps<'a, T> {
  builder: &'a mut GraphDsl,
  outlet: Outlet<T>,
}

impl<'a, T> PortOps<'a, T> {
  pub(crate) fn new(builder: &'a mut GraphDsl, outlet: Outlet<T>) -> Self {
    Self { builder, outlet }
  }

  /// Wires the outlet to `inlet` (`~>`).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn to(self, inlet: Inlet<T>) -> Result<(), GraphWiringError> {
    self.builder.connect(self.outlet, inlet)
  }

  /// Wires the outlet through a flow and continues at its output.
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn via<O>(self, flow: &FlowShape<T, O>) -> Result<PortOps<'a, O>, GraphWiringError> {
    self.builder.connect(self.outlet, flow.inlet())?;
    Ok(PortOps::new(self.builder, flow.outlet()))
  }

  /// Wires the outlet through a new [`StatefulMapConcatStage`] and continues at its output
  /// (`statefulMapConcat`, `Flow.scala:1299`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn stateful_map_concat<O, F, I>(
    self,
    create: impl Fn() -> F + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    T: Send + 'static,
    O: Send + 'static,
    F: FnMut(T) -> I + Send + 'static,
    I: IntoIterator<Item = O>,
    I::IntoIter: Send + 'static,
  {
    let stage = self.builder.add(TypedFlow::new(StatefulMapConcatStage::new(create)));
    self.via(&stage)
  }

  /// Wires the outlet to the lowest free inlet of `junction` (`~>` on a fan-in shape).
  ///
  /// # Errors
  /// Returns a wiring error if no inlet is free or the outlet cannot connect to it.
  pub fn to_fan_in<O>(self, junction: &UniformFanInShape<T, O>) -> Result<Inlet<T>, GraphWiringError> {
    self.builder.connect_to_fan_in(self.outlet, junction)
  }

  /// Rejects attributes on chained port operations (`Graph.scala:1944-1951`).
  ///
  /// # Errors
  /// Always returns `GraphWiringError::PortOpsAttributes`.
  pub fn with_attributes(self, _attributes: Attributes) -> Result<Self, GraphWiringError> {
    Err(GraphWiringError::PortOpsAttributes)
  }
}

impl<'a, T: Send + 'static> PortOps<'a, T> {
  /// Adds a `takeWhile` stage, wires the outlet to it, and continues at its output: elements pass
  /// while `p` holds, and the first one that it refuses ends the stream and passes only if
  /// `inclusive` (`FlowOps.takeWhile`, `Flow.scala:1689-1731`, through `Graph.scala:1930-1960`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn take_while(
    self,
    p: impl Fn(&T) -> bool + Send + Sync + 'static,
    inclusive: bool,
  ) -> Result<PortOps<'a, T>, GraphWiringError> {
    let flow = self.builder.add(TypedFlow::new(TakeWhileStage::new(p, inclusive)));
    self.via(&flow)
  }

  /// Does what [`take_while`](Self::take_while) does, up to and including the first element that
  /// satisfies `p` (`FlowOps.takeUntil`, `Flow.scala:1708`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn take_until(self, p: impl Fn(&T) -> bool + Send + Sync + 'static) -> Result<PortOps<'a, T>, GraphWiringError> {
    self.take_while(move |element| !p(element), true)
  }

  /// Emits every element of the collection that `f` makes of an element (`mapConcat`, `Flow.scala:1159`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn map_concat<O: Send + 'static, It>(
    self,
    f: impl Fn(T) -> It + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    It: IntoIterator<Item = O> + 'static,
    It::IntoIter: Send + 'static,
  {
    self.through(MapConcatStage::new(f))
  }

  /// Like [`map_concat`](Self::map_concat); an `Err` of `f` or of its iterator goes to the supervision
  /// strategy as a thrown exception does.
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn try_map_concat<O: Send + 'static, It, E>(
    self,
    f: impl Fn(T) -> Result<It, E> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    It: IntoIterator<Item = Result<O, E>> + 'static,
    It::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    self.through(MapConcatStage::try_new(f))
  }

  /// Runs the source that `f` makes of an element, and emits its elements before it takes the next element
  /// (`flatMapConcat`, `Flow.scala:2802`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn flat_map_concat<O: Send + 'static, M: Send + 'static>(
    self,
    f: impl Fn(T) -> Source<O, M> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError> {
    self.append(MapStage::new(f))?.append(FlattenStage::merge(NonZeroUsize::MIN))
  }

  /// Like [`flat_map_concat`](Self::flat_map_concat); an `Err` of `f` goes to the supervision strategy as a
  /// thrown exception does.
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn try_flat_map_concat<O: Send + 'static, M: Send + 'static, E>(
    self,
    f: impl Fn(T) -> Result<Source<O, M>, E> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    E: Error + Send + Sync + 'static,
  {
    self.append(MapStage::try_new(f))?.append(FlattenStage::merge(NonZeroUsize::MIN))
  }

  /// Fails the stream when more than `max` elements arrive (`limit`, `Flow.scala:1927`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn limit(self, max: i64) -> Result<Self, GraphWiringError> {
    self.limit_weighted(max, |_| 1)
  }

  /// Fails the stream when the costs `cost(element)` add up to more than `max` (`limitWeighted`,
  /// `Flow.scala:1953`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn limit_weighted(
    self,
    max: i64,
    cost: impl Fn(&T) -> i64 + Send + Sync + 'static,
  ) -> Result<Self, GraphWiringError> {
    self.through(LimitWeightedStage::new(max, cost))
  }

  /// Like [`limit_weighted`](Self::limit_weighted); an `Err` of `cost` goes to the supervision strategy as
  /// a thrown exception does.
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn try_limit_weighted<E>(
    self,
    max: i64,
    cost: impl Fn(&T) -> Result<i64, E> + Send + Sync + 'static,
  ) -> Result<Self, GraphWiringError>
  where
    E: Error + Send + Sync + 'static,
  {
    self.through(LimitWeightedStage::try_new(max, cost))
  }

  fn through<S: TypedFlowStage<In = T>>(self, stage: S) -> Result<PortOps<'a, S::Out>, GraphWiringError> {
    let flow = self.builder.add(TypedFlow::new(stage));
    self.via(&flow)
  }

  /// Emits what `partial` answers `Some` for, and skips the other elements (`collect`, `Flow.scala:1764`).
  ///
  /// The supervision strategy decides about a panic of `partial`: `Stop` fails the stream, and `Resume` and
  /// `Restart` skip the element (`Ops.scala:257-265`). See also [`try_collect`](Self::try_collect).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn collect<Next: Send + 'static>(
    self,
    partial: impl Fn(T) -> Option<Next> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, Next>, GraphWiringError> {
    self.append(CollectStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect`](Self::collect), with a function that may fail. The supervision strategy decides about
  /// its error as about a panic, also where a panic cannot be caught.
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn try_collect<Next: Send + 'static, E>(
    self,
    partial: impl Fn(T) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, Next>, GraphWiringError>
  where
    E: Error + Send + Sync + 'static,
  {
    self.append(CollectStage::new(move |element| partial(element).map_err(StreamError::from_error)))
  }

  /// Emits the first `Some` that `partial` answers and completes with it, which cancels the upstream
  /// (`collectFirst`, `Flow.scala:1783`). Elements before it are skipped.
  ///
  /// The supervision strategy decides about a panic of `partial`: `Stop` fails the stream, and `Resume` and
  /// `Restart` skip the element (`CollectFirst.scala:61-70`). See also [`try_collect_first`](Self::try_collect_first).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn collect_first<Next: Send + 'static>(
    self,
    partial: impl Fn(T) -> Option<Next> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, Next>, GraphWiringError> {
    self.append(CollectFirstStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect_first`](Self::collect_first), with a function that may fail. The supervision strategy decides
  /// about its error as about a panic, also where a panic cannot be caught.
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn try_collect_first<Next: Send + 'static, E>(
    self,
    partial: impl Fn(T) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, Next>, GraphWiringError>
  where
    E: Error + Send + Sync + 'static,
  {
    self.append(CollectFirstStage::new(move |element| partial(element).map_err(StreamError::from_error)))
  }

  /// Emits what `partial` answers `Some` for, and completes at the first `None`, which cancels the upstream
  /// (`collectWhile`, `Flow.scala:1804`). Nothing is emitted for that element.
  ///
  /// The supervision strategy decides about a panic of `partial`: `Stop` fails the stream, and `Resume` and
  /// `Restart` skip the element (`CollectWhile.scala:59-68`). See also [`try_collect_while`](Self::try_collect_while).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn collect_while<Next: Send + 'static>(
    self,
    partial: impl Fn(T) -> Option<Next> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, Next>, GraphWiringError> {
    self.append(CollectWhileStage::new(move |element| Ok(partial(element))))
  }

  /// Like [`collect_while`](Self::collect_while), with a function that may fail. The supervision strategy decides
  /// about its error as about a panic, also where a panic cannot be caught.
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn try_collect_while<Next: Send + 'static, E>(
    self,
    partial: impl Fn(T) -> Result<Option<Next>, E> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, Next>, GraphWiringError>
  where
    E: Error + Send + Sync + 'static,
  {
    self.append(CollectWhileStage::new(move |element| partial(element).map_err(StreamError::from_error)))
  }

  /// Drops the first `count` elements, none for a count of zero or less (`drop`, `Flow.scala:2344`).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn drop(self, count: i64) -> Result<Self, GraphWiringError> {
    self.append(DropStage::new(count))
  }

  /// Emits the first `count` elements, and completes together with the last of them (`take`,
  /// `Flow.scala:2380`).
  ///
  /// For a count of zero or less it completes at the first demand, without asking its upstream.
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn take(self, count: i64) -> Result<Self, GraphWiringError> {
    self.append(TakeStage::new(count))
  }

  /// Pairs each element with its index, which starts at zero in each materialization (`zipWithIndex`,
  /// `Flow.scala:3389`).
  ///
  /// # Errors
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn zip_with_index(self) -> Result<PortOps<'a, (T, i64)>, GraphWiringError> {
    self.append(ZipWithIndexStage::new())
  }

  /// Combines each new element of the outlet or of `that` with the latest element of the other one
  /// (`zipLatestWith`, `Flow.scala:3341-3363`), as [`Flow::zip_latest_with`] does.
  ///
  /// # Errors
  /// Returns a wiring error if a port is unknown or already connected.
  pub fn zip_latest_with<T2, O, M>(
    self,
    that: Source<T2, M>,
    eager_complete: bool,
    combine: impl Fn(T, T2) -> O + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    T: Clone + Send + 'static,
    T2: Clone + Send + 'static,
    O: Send + 'static,
    M: Send + 'static,
  {
    self.zip_latest(ZipLatestWith::new(move |(left, right)| combine(left, right), eager_complete), that)
  }

  /// Like [`zip_latest_with`](Self::zip_latest_with), with a `combine` that may return an error, which fails
  /// the stream like a panic.
  ///
  /// # Errors
  /// Returns a wiring error if a port is unknown or already connected.
  pub fn try_zip_latest_with<T2, O, M, E>(
    self,
    that: Source<T2, M>,
    eager_complete: bool,
    combine: impl Fn(T, T2) -> Result<O, E> + Send + Sync + 'static,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    T: Clone + Send + 'static,
    T2: Clone + Send + 'static,
    O: Send + 'static,
    M: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    self.zip_latest(ZipLatestWith::try_new(move |(left, right)| combine(left, right), eager_complete), that)
  }

  fn zip_latest<T2, O, M>(
    self,
    junction: ZipLatestWith<(T, T2), O>,
    that: Source<T2, M>,
  ) -> Result<PortOps<'a, O>, GraphWiringError>
  where
    T: Clone + Send + 'static,
    T2: Clone + Send + 'static,
    O: Send + 'static,
    M: Send + 'static,
  {
    let (shape, value) = Flow::zipping_latest(junction, that).graph().add_to(self.builder)?;
    self.builder.discard(value)?;
    self.via(&shape)
  }

  /// Demultiplexes the outlet's elements into separate substreams, one per computed key
  /// (`FlowOps.groupBy`, `Flow.scala:2722-2751`, through `Graph.scala:1930-1960`).
  ///
  /// # Errors
  ///
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn group_by<K: Ord + Clone + Send + 'static>(
    self,
    max_substreams: usize,
    f: impl Fn(&T) -> K + Send + Sync + 'static,
    allow_closed_substream_recreation: bool,
  ) -> Result<SubFlow<PortOps<'a, SubSource<T>>, T, T>, GraphWiringError> {
    let stage = GroupByStage::new(max_substreams, move |elem| Ok(f(elem)))
      .with_allow_closed_substream_recreation(allow_closed_substream_recreation);
    Ok(SubFlow::new(self.append(stage)?))
  }

  /// Like [`group_by`](Self::group_by), supervising an `Err` of `f` as a thrown exception.
  ///
  /// # Errors
  ///
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn try_group_by<K: Ord + Clone + Send + 'static, E: Error + Send + Sync + 'static>(
    self,
    max_substreams: usize,
    f: impl Fn(&T) -> Result<K, E> + Send + Sync + 'static,
    allow_closed_substream_recreation: bool,
  ) -> Result<SubFlow<PortOps<'a, SubSource<T>>, T, T>, GraphWiringError> {
    let stage = GroupByStage::new(max_substreams, move |elem| f(elem).map_err(StreamError::from_error))
      .with_allow_closed_substream_recreation(allow_closed_substream_recreation);
    Ok(SubFlow::new(self.append(stage)?))
  }

  /// Like [`group_by`](Self::group_by), where `None` stands for Pekko's `null` key and fails with
  /// [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) (`StreamOfStreams.scala:474`).
  ///
  /// # Errors
  ///
  /// Returns a wiring error if either port is unknown or already connected.
  pub fn group_by_optional<K: Ord + Clone + Send + 'static>(
    self,
    max_substreams: usize,
    f: impl Fn(&T) -> Option<K> + Send + Sync + 'static,
    allow_closed_substream_recreation: bool,
  ) -> Result<SubFlow<PortOps<'a, SubSource<T>>, T, T>, GraphWiringError> {
    let stage = GroupByStage::new_optional(max_substreams, f)
      .with_allow_closed_substream_recreation(allow_closed_substream_recreation);
    Ok(SubFlow::new(self.append(stage)?))
  }

  pub(crate) fn via_flow<O: Send + 'static>(
    self,
    flow: Flow<T, O, NotUsed>,
  ) -> Result<PortOps<'a, O>, GraphWiringError> {
    let (shape, value) = flow.into_graph().add_to(self.builder)?;
    self.builder.discard(value)?;
    self.via(&shape)
  }

  pub(crate) fn connect_sink(self, sink: Sink<T, NotUsed>) -> Result<(), GraphWiringError> {
    let (inlet, value) = sink.graph().add_to(self.builder)?;
    self.builder.discard(value)?;
    self.to(inlet)
  }

  /// Emits the elements of `those`, one source after the other, once the outlet has completed, and
  /// continues behind them (`FlowOps.concatAllLazy`, `Flow.scala:3718-3719`, through
  /// `Graph.scala:1930-1960`). It does what [`Flow::concat_all_lazy`] does.
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected, or the one with which a source
  /// of `those` failed to build.
  pub fn concat_all_lazy<Mat: Send + 'static>(
    self,
    those: impl IntoIterator<Item = Source<T, Mat>>,
  ) -> Result<PortOps<'a, T>, GraphWiringError> {
    let Some(concat) = Flow::followed_by(those) else {
      return Ok(self);
    };
    let (flow, value) = concat.graph().add_to(self.builder)?;
    self.builder.discard(value)?;
    self.via(&flow)
  }

  /// Adds `stage` to the graph and wires the outlet through it.
  fn append<S: TypedFlowStage<In = T, Mat = NotUsed>>(self, stage: S) -> Result<PortOps<'a, S::Out>, GraphWiringError>
  where
    S::Out: Send + 'static,
  {
    let (shape, value) = GraphFlow::from_flow_stage(stage).add_to(self.builder)?;
    self.builder.discard(value)?;
    self.via(&shape)
  }
}

impl<'a, T: Send + 'static, M: Send + 'static> PortOps<'a, Source<T, M>> {
  /// Emits the elements of each source before it takes the next one (`flatten`, `Flow.scala:2846`).
  ///
  /// # Errors
  /// Returns a wiring error if the outlet is unknown or already connected.
  pub fn flatten(self) -> Result<PortOps<'a, T>, GraphWiringError> {
    self.flat_map_concat(|source| source)
  }
}
