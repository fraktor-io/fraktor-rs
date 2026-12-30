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

//! Reusable stream `Sink` blueprint (`Sink.asPublisher`, `Sink.fromSubscriber`).

use alloc::{boxed::Box, string::String, vec::Vec};
use core::{convert::Infallible, error::Error, future::Future, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  logging::{LogClass, LogPublisher},
  scheduler::{FnSchedulerTask, SchedulerTask},
};
use fraktor_stream_domain::graph_ops::PortName;

use super::{sink_stage_graph::SinkStageGraph, Flow, Source};
use crate::kernel::{
  async_map::map_async_unordered::MapAsyncUnorderedStage,
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  boundary::{Publisher, Subscriber, VirtualPublisher},
  error::{NoSuchElementError, StreamError},
  graph_ops::{GraphFlow, GraphFragment},
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::{HeadSink, SeqStage, SinkValue, TakeLastSink},
    sink::{fanout_publisher::FanoutPublisherBridgeStage, ForeachSink, SinkCompletion},
    AccumulateStage, SinkStage,
  },
  shape::{FlowShape, Inlet},
  stage::CreateContext,
  substream::SourceSink,
  sync::Arc,
  traversal::{Keep, NotUsed, SinkModule},
};

type TakePublisher<In> = Box<dyn FnOnce(Arc<dyn Publisher<In>>) -> Result<(), StreamError> + Send>;

/// A reusable stream consumer blueprint consuming elements of type `In` and materializing `Mat`.
pub struct Sink<In, Mat> {
  graph: GraphFragment<Inlet<In>, Mat>,
}

impl<In, Mat> Clone for Sink<In, Mat> {
  fn clone(&self) -> Self {
    Self { graph: self.graph.clone() }
  }
}

impl<In: Clone + Send + 'static> Sink<In, Arc<dyn Publisher<In>>> {
  /// Materializes a [`Publisher`] (`Sink.asPublisher`, `Sink.scala:307-309`).
  ///
  /// With `fanout` it serves several subscribers. The largest size of the
  /// [`InputBufferAttribute`](crate::kernel::attributes::InputBufferAttribute) is how many elements the fastest
  /// subscriber can be ahead of the slowest one, and the stream is cancelled when its last subscriber leaves.
  /// Without `fanout` it serves one subscriber and rejects any other.
  ///
  /// Without a subscriber within the [`SubscriptionTimeoutAttribute`] the publisher acts by its mode.
  #[must_use]
  pub fn as_publisher(fanout: bool) -> Self {
    if fanout {
      return Flow::from_graph(GraphFlow::identity())
        .async_boundary()
        .to_mat(Self::from_stage(FanoutPublisherBridgeStage::new()), Keep::right);
    }
    Self::from_module(
      "PublisherSink",
      SinkModule::new(|cx| {
        let publisher = Arc::new(VirtualPublisher::new());
        schedule_subscription_timeout(&publisher, cx)?;
        let materialized: Box<dyn Publisher<In>> = Box::new(publisher.clone());
        let take: TakePublisher<In> = Box::new(move |upstream| publisher.register_publisher(upstream));
        Ok((take, Arc::<dyn Publisher<In>>::from(materialized)))
      }),
    )
  }
}

fn schedule_subscription_timeout<In: Send + 'static>(
  publisher: &Arc<VirtualPublisher<In>>,
  cx: &CreateContext<'_>,
) -> Result<(), StreamError> {
  let timeout = cx.inherited().get::<SubscriptionTimeoutAttribute>().copied();
  let Some(timeout) = timeout.filter(|timeout| timeout.mode() != SubscriptionTimeoutMode::Noop) else {
    return Ok(());
  };
  let Some(supervisor) = cx.env().supervisor() else {
    return Ok(());
  };
  let (system, publisher) = (supervisor.system(), publisher.clone());
  let log = LogPublisher::new(supervisor.event_stream(), "VirtualPublisher", LogClass::new(0));
  let task: Box<dyn SchedulerTask> = Box::new(FnSchedulerTask::new(move || {
    if let Err(error) = publisher.on_subscription_timeout(timeout.mode()) {
      log.error(Arc::new(error), "Subscription timeout cancellation failed", &[] as &[&str]);
    }
  }));
  let delay = Duration::from_millis(timeout.timeout_millis());
  let scheduled = system.scheduler().schedule_once(delay, Arc::from(task), system.default_task_executor());
  scheduled.map(drop).map_err(StreamError::from_error)
}

impl<In: Send + 'static> Sink<In, NotUsed> {
  /// Attaches an existing [`Subscriber`] directly to the upstream [`Publisher`]
  /// (`Sink.fromSubscriber`, `Sink.scala:179`).
  #[must_use]
  pub fn from_subscriber(subscriber: Arc<dyn Subscriber<In>>) -> Self {
    Self::from_subscriber_factory(move || (subscriber.clone(), NotUsed))
  }
}

impl<In: Send + 'static> Sink<In, SinkCompletion> {
  /// Consumes and discards every element (`Sink.ignore`, `Sink.scala:329`).
  #[must_use]
  pub fn ignore() -> Self {
    Self::from_stage(ForeachSink::new(drop::<In>))
  }

  /// Calls `f` for each element and runs at most `parallelism` of the returned futures together
  /// (`Sink.foreachAsync`, `Sink.scala:352-353`).
  ///
  /// The materialized value completes once the upstream has completed and every future has ended. It fails
  /// with the error of the stream. The supervision strategy decides about an `Err` or a panic of `f` and of
  /// its future: `Stop` fails the stream, `Resume` and `Restart` skip the element.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) when `parallelism < 1`
  /// (`Ops.scala:1505`).
  pub fn foreach_async<Fut>(
    parallelism: i32,
    f: impl Fn(In) -> Result<Fut, StreamError> + Send + Sync + 'static,
  ) -> Result<Self, StreamError>
  where
    Fut: Future<Output = Result<(), StreamError>> + Send + 'static,
  {
    let calls = Flow::from_graph(GraphFlow::from_flow_stage(MapAsyncUnorderedStage::new(parallelism, f)?));
    Ok(calls.to_mat(Sink::ignore(), Keep::right).named("foreachAsyncSink"))
  }
}

impl<In: Send + 'static> Sink<In, SinkValue<In>> {
  /// Materializes the first element (`Sink.head`, `Sink.scala:195-200`).
  fn head() -> Self {
    Self::from_stage(HeadSink::new()).with_attributes(Attributes::name("headSink"))
  }

  /// Materializes the last element (`Sink.last`, `Sink.scala:219-224`).
  ///
  /// The value fails with a [`NoSuchElementError`] if the stream completes without an element, and with the
  /// error of the stream if it fails. See also [`last_option`](Sink::last_option).
  #[must_use]
  pub fn last() -> Self {
    let last = TakeLastSink::of_one(|mut elements: Vec<In>| {
      elements.pop().ok_or_else(|| StreamError::from_error(NoSuchElementError::new("last of empty stream")))
    });
    Self::from_stage(last).with_attributes(Attributes::name("lastSink"))
  }

  /// Materializes the reduction of all elements, which starts with the first one (`Sink.reduce`,
  /// `Sink.scala:552-553`). `f` updates its first argument in place.
  ///
  /// The value fails with a [`NoSuchElementError`] if the stream completes without an element.
  #[must_use]
  pub fn reduce(f: impl Fn(&mut In, In) + Send + Sync + 'static) -> Self {
    Self::try_reduce::<Infallible>(move |reduced, element| {
      f(reduced, element);
      Ok(())
    })
  }

  /// Like [`reduce`](Self::reduce), supervising errors from `f` as
  /// [`AccumulateStage::try_reduce`] does.
  #[must_use]
  pub fn try_reduce<E: Error + Send + Sync + 'static>(
    f: impl Fn(&mut In, In) -> Result<(), E> + Send + Sync + 'static,
  ) -> Self {
    Flow::from_graph(GraphFlow::from_flow_stage(AccumulateStage::try_reduce(f)))
      .to_mat(Self::head(), Keep::right)
      .named("reduceSink")
  }
}

impl<In: Send + 'static> Sink<In, SinkValue<Option<In>>> {
  /// Materializes the last element, or `None` if the stream completes without one (`Sink.lastOption`,
  /// `Sink.scala:233-237`). The value fails with the error of the stream if it fails.
  #[must_use]
  pub fn last_option() -> Self {
    Self::from_stage(TakeLastSink::of_one(|mut elements: Vec<In>| Ok(elements.pop())))
      .with_attributes(Attributes::name("lastOptionSink"))
  }
}

impl<In: Send + 'static> Sink<In, Source<In>> {
  /// Materializes a [`Source`] of the elements that this sink receives (`Sink.source`, `Sink.scala:322`).
  ///
  /// The source is a live view of the stream and has one receiver. A second materialization of it fails. The source
  /// asks for no element before its receiver does.
  ///
  /// The [`SubscriptionTimeoutAttribute`] says what happens to a source that nobody runs. By default the stream is
  /// cancelled, and a later receiver gets a
  /// [`SubscriptionTimeoutError`](crate::kernel::error::SubscriptionTimeoutError).
  #[must_use]
  pub fn source() -> Self {
    Self::from_graph(GraphFragment::from_stage(SourceSink::new()))
  }
}

impl<In: Send + 'static> Sink<In, SinkValue<Vec<In>>> {
  /// Collects every element into a `Vec`, which is the materialized value once the upstream completes
  /// (`Sink.seq`, `Sink.scala:259`).
  ///
  /// The number of elements is not bounded. The value fails with the error of the upstream, or with an
  /// abrupt termination when the stream ends in no other way.
  #[must_use]
  pub fn seq() -> Self {
    Self::from_stage(SeqStage::<In, Vec<In>>::new())
  }
}

impl<In: Send + 'static, That: Default + Extend<In> + Send + 'static> Sink<In, SinkValue<That>> {
  /// Collects every element into a `That`, which is the materialized value once the upstream completes
  /// (`Sink.collection`, `Sink.scala:292-294`).
  ///
  /// Each run starts with an empty `That` and adds the elements one by one. Their number is not bounded. The value
  /// fails with the error of the upstream, or with an abrupt termination when the stream ends in no other way. See
  /// also [`seq`](Sink::seq).
  #[must_use]
  pub fn collection() -> Self {
    Self::from_stage(SeqStage::<In, That>::new())
  }
}

impl<In: Send + 'static, Mat: Send + 'static> Sink<In, Mat> {
  /// Wraps a graph with one open inlet and its attributes (`Sink.fromGraph`, `Sink.scala:151`).
  #[must_use]
  pub const fn from_graph(graph: GraphFragment<Inlet<In>, Mat>) -> Self {
    Self { graph }
  }

  /// Creates a [`Subscriber`] and a materialized value for each materialization
  /// (`SinkModule.create`, `Sinks.scala:51-81`).
  #[must_use]
  pub fn from_subscriber_factory(create: impl Fn() -> (Arc<dyn Subscriber<In>>, Mat) + Send + Sync + 'static) -> Self {
    Self::from_module(
      "SubscriberSink",
      SinkModule::new(move |_cx| {
        let (subscriber, mat) = create();
        let take: TakePublisher<In> = Box::new(move |upstream| upstream.subscribe(subscriber));
        Ok((take, mat))
      }),
    )
  }

  fn from_module(owner: &'static str, module: SinkModule) -> Self {
    let inlet = PortName::new(owner, "in");
    Self { graph: GraphFragment::new(move |builder| Ok(builder.add_sink_module(inlet, module))) }
  }

  pub(crate) fn from_stage(stage: impl SinkStage<Mat = Mat>) -> Self {
    Self { graph: GraphFragment::from_stage(SinkStageGraph::new(stage)) }
  }

  /// Defers sink construction until the stream starts, exposing the materializer and the
  /// [`Attributes`] of this sink (`Sink.fromMaterializer`, `Sink.scala:167`).
  ///
  /// The materialized value completes with the one of the created sink, or with the error of `factory`,
  /// which cancels the upstream.
  #[must_use]
  pub fn from_materializer(
    factory: impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + Send + Sync + 'static,
  ) -> Sink<In, SinkValue<Mat>> {
    Flow::from_materializer(move |materializer, attributes| {
      Ok(factory(materializer, attributes)?.into_signalling_flow())
    })
    .to_mat(Sink::head(), Keep::left)
  }

  /// This sink with an outlet that emits once the sink is materialized (`Sink.scala:170-172`).
  ///
  /// The open outlet keeps a deferred sink running when its upstream is already over. Upstream emits the
  /// materialized value into a `Sink.head` whose value nobody gets, so a [`NotUsed`] takes its place here:
  /// `Mat` need not be `Clone`.
  fn into_signalling_flow(self) -> Flow<In, NotUsed, Mat> {
    Flow::from_graph(GraphFragment::new(move |builder| {
      let (inlet, mat) = self.graph.add_to(builder)?;
      let signal = builder.not_used();
      let (outlet, signal) = builder.materialized_value(signal)?;
      let mat = builder.combine(mat, signal, |mat, NotUsed| mat)?;
      Ok((FlowShape::new(inlet, outlet), mat))
    }))
  }

  /// Transforms the materialized value of this sink (`Sink.mapMaterializedValue`).
  #[must_use]
  pub fn map_materialized_value<Mat2: Send + 'static>(
    self,
    map: impl Fn(Mat) -> Mat2 + Send + Sync + 'static,
  ) -> Sink<In, Mat2> {
    Sink { graph: self.graph.map_materialized_value(map) }
  }

  /// Returns this sink's own [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    self.graph.attributes()
  }

  /// Replaces this sink's attributes (`Sink.withAttributes`).
  #[must_use]
  pub fn with_attributes(self, attributes: Attributes) -> Self {
    Self { graph: self.graph.with_attributes(attributes) }
  }

  /// Combines `attributes` onto this sink (`Sink.addAttributes`).
  #[must_use]
  pub fn add_attributes(self, attributes: Attributes) -> Self {
    Self { graph: self.graph.add_attributes(attributes) }
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`Sink.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Runs this sink in an island of its own, on an actor of its own (`Sink.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Returns the graph of this sink, to import it into a
  /// [`GraphDsl`](crate::kernel::graph_ops::GraphDsl) (`Sink` is a `Graph[SinkShape]`).
  #[must_use]
  pub const fn graph(&self) -> &GraphFragment<Inlet<In>, Mat> {
    &self.graph
  }
}
