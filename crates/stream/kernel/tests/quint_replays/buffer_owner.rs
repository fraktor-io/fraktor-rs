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

//! The owners of element buffers in real streams, each full of three user values.

use std::{
  collections::BTreeMap,
  future::{self, Future},
  marker::PhantomData,
  num::NonZeroUsize,
  pin::{pin, Pin},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  task::{Context, Wake, Waker},
};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSink, ActorRefSource, CompletionMatcher, FailureMatcher},
  async_map::{
    map_async::MapAsyncStage,
    map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
    map_async_unordered::MapAsyncUnorderedStage,
  },
  attributes::{Attributes, MaxFixedBufferSizeAttribute},
  boundary::{ActorOutputBoundary, BatchingActorInputBoundary, Publisher, Subscriber, Subscription},
  buffer::{ResizableMultiReaderRingBuffer, RingCursor},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::queue::{BoundedQueueStage, OfferFuture, QueueOfferResult, QueueSinkStage, QueueSourceStage},
  graph_ops::{GraphFragment, GraphStage},
  hub::{broadcast::BroadcastHub, merge::MergeHub, partition::PartitionHub},
  operators::{
    basic_sources_sinks::TakeLastSink,
    flatten::FlattenStage,
    windowing::{GroupedAdjacentByWeightedStage, GroupedWeightedStage, SlidingStage},
    BufferStage, FlowStage, OverflowStrategy, SinkStage, SourceStage, TypedFlowStage,
  },
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  substream::{
    prefix_and_tail::{FlatMapPrefixStage, PrefixAndTailStage},
    source::SubSource,
    GroupByStage,
  },
  traversal::{Keep, NotUsed},
};
use serde::Deserialize;

use super::{
  marked_value::{Journal, Marked, Seats},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

/// The size from which `buffer` takes a `BoundedBuffer` when the attribute allows no larger fixed one.
const BOUNDED: u32 = 128;
/// Behind the numbers of the three values.
const PLAIN: u32 = 3;

/// An owner of elements and the way in which it lets go of all of them.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Owner {
  /// `ActorOutputBoundary` with three elements, cancelled by its subscriber.
  OutputElements,
  /// `ActorOutputBoundary` with an element, its subscriber and its hook for the demand, cancelled.
  OutputParts,
  /// `BatchingActorInputBoundary`, cancelled.
  InputBoundary,
  /// `buffer` with a `BoundedBuffer` and `OverflowStrategy.dropBuffer`, which overflows.
  BoundedBuffer,
  /// The same with a `FixedSizeBuffer`.
  FixedBuffer,
  /// `Source.actorRef` with `OverflowStrategy.dropBuffer`, which overflows.
  ActorRefSource,
  /// `Source.queue` with backpressure, cancelled.
  SourceQueue,
  /// `Source.queue(bufferSize)`, which fails.
  BoundedQueue,
  /// `PartitionHub` without a consumer, whose producer fails.
  PartitionHub,
  /// `BroadcastHub` without a consumer, whose producer fails.
  BroadcastHub,
  /// `Sink.takeLast`, whose upstream fails.
  TakeLast,
  /// `sliding` with a window that is not full, whose upstream fails.
  Sliding,
  /// `flatMapMerge` whose inner sources wait with an element each, cancelled.
  Flatten,
  /// `groupBy` with the keys of three open substreams, whose upstream fails.
  GroupBy,
  // The owners below are not in the spec. Each takes another way out of a buffer above, or was found beside them.
  OutputFails,
  OutputAborts,
  OutputBadRequest,
  OutputCompletes,
  OutputDropped,
  InputDropped,
  BoundedBufferCancelled,
  FixedBufferCancelled,
  BufferDropsHead,
  BufferDropsTail,
  SourceQueuePending,
  SourceQueueFails,
  SourceQueueDropsBuffer,
  SourceQueueDropsHead,
  BoundedQueueCancelled,
  BoundedQueueStopped,
  PartitionConsumer,
  /// `MergeHub` whose downstream has not asked, cancelled.
  MergeHub,
  TakeLastStopped,
  SlidingSkips,
  /// `flatMapConcat` with three sources that failed behind the head.
  FlattenConcat,
  GroupByCompletes,
  SinkQueue,
  BackpressureSink,
  RecoverSource,
  GroupedWeighted,
  GroupedAdjacent,
  FlatMapPrefix,
  PrefixAndTail,
  MapAsync,
  MapAsyncUnordered,
  MapAsyncPartitioned,
  RingDropped,
  RingReader,
}

/// Lets the owner go, by the given failure where it fails. Returns whether it gave its last signal: the promise, the
/// hook, or the end of the stream.
pub(crate) type End = Box<dyn FnOnce(&StreamError) -> bool>;

struct SourceGraph<S, T>(S, PhantomData<fn(T)>);
struct SinkGraph<S, T>(S, PhantomData<fn(T)>);

impl<S: SourceStage, T: 'static> GraphStage for SourceGraph<S, T> {
  type Mat = S::Mat;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, S::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(outlets[0], cx)
  }
}

impl<S: SinkStage, T: 'static> GraphStage for SinkGraph<S, T> {
  type Mat = S::Mat;
  type Shape = Inlet<T>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    _: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, S::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(inlets[0], cx)
  }
}

fn source_of<S: SourceStage>(stage: S) -> Source<Marked, S::Mat> {
  Source::from_graph(GraphFragment::from_stage(SourceGraph(stage, PhantomData::<fn(Marked)>)))
}

fn sink_of<S: SinkStage>(stage: S) -> Sink<Marked, S::Mat> {
  Sink::from_graph(GraphFragment::from_stage(SinkGraph(stage, PhantomData::<fn(Marked)>)))
}

/// Lets an element go in front of the receiver, which counts it only.
fn counted<T: Send + 'static>() -> Flow<T, u32, NotUsed> {
  Flow::from_function(|element: T| {
    drop(element);
    0
  })
}

/// A running stream between a sender and a receiver that do only what a test says.
struct Line {
  system: RestingSystem,
  sender: PortUser,
  receiver: PortUser,
  journal: Journal,
}

impl Line {
  fn new(journal: &Journal) -> Self {
    let (sender, receiver) = (PortUser::default(), PortUser::default());
    Self { system: RestingSystem::on_this_thread(), sender, receiver, journal: journal.clone() }
  }

  fn source(&self) -> Source<u32, NotUsed> {
    Source::from_graph(GraphFragment::from_stage(self.sender.clone().stage((0, 1), |stage| Outlet::new(stage, 0))))
  }

  fn sink(&self) -> Sink<u32, NotUsed> {
    Sink::from_graph(GraphFragment::from_stage(self.receiver.clone().stage((1, 0), |stage| Inlet::new(stage, 0))))
  }

  fn run<M: Send + 'static>(&mut self, source: Source<u32, M>, attributes: Attributes) -> M {
    let source = source.add_attributes(attributes);
    let mat = source.to(self.sink()).run(&self.system.materializer).expect("a running stream");
    self.system.rest();
    mat
  }

  /// Runs `operator` between the sender and the receiver.
  fn through(journal: &Journal, operator: Flow<u32, u32, NotUsed>, attributes: Attributes) -> Self {
    let mut line = Self::new(journal);
    line.run(line.source().via(operator), attributes);
    line
  }

  /// The next failure of the receiver is the last signal if it is `failure`.
  fn expect_failure(&self, failure: &StreamError) {
    let (journal, failure) = (self.journal.clone(), failure.to_string());
    self.receiver.watch(move |sight| {
      if sight.failure.as_ref().is_some_and(|heard| heard.to_string() == failure) {
        journal.signalled();
      }
    });
  }

  /// Lets a new receiver read `source`, which has failed if there is a `failure`.
  fn attach(&mut self, source: &Source<Marked, NotUsed>, failure: Option<&StreamError>) {
    self.receiver = PortUser::default();
    if let Some(failure) = failure {
      self.expect_failure(failure);
    }
    self.run(source.clone().via(counted()), Attributes::none());
  }

  /// Runs `sink` behind the sender.
  fn into<M: Send + 'static>(journal: &Journal, sink: Sink<u32, M>) -> (Self, M) {
    let mut line = Self::new(journal);
    let mat = line.source().to_mat(sink, Keep::right).run(&line.system.materializer).expect("a running stream");
    line.system.rest();
    (line, mat)
  }

  /// Runs `source` in front of the receiver.
  fn from<M: Send + 'static>(journal: &Journal, source: Source<Marked, M>) -> (Self, M) {
    let mut line = Self::new(journal);
    let mat = line.run(source.via(counted()), Attributes::none());
    (line, mat)
  }

  fn send(&mut self, number: u32) {
    assert!(self.sender.sight().asked, "the operator has room for {number}");
    self.sender.act(Act::Give(number));
    self.system.rest();
  }

  fn send_three(&mut self) {
    (0..PLAIN).for_each(|number| self.send(number));
  }

  fn ask(&mut self) {
    self.receiver.act(Act::Ask);
    self.system.rest();
  }

  /// The upstream fails. Returns whether the receiver hears of that failure and of no other.
  fn fail(&mut self, failure: &StreamError) -> bool {
    self.expect_failure(failure);
    self.sender.act(Act::Fail(failure.clone()));
    self.system.rest();
    self.receiver_heard(failure)
  }

  fn receiver_heard(&self, failure: &StreamError) -> bool {
    self.receiver.sight().failure.as_ref().is_some_and(|error| error.to_string() == failure.to_string())
  }

  /// The receiver cancels. Returns whether the sender hears of it, without a failure.
  fn cancel(&mut self) -> bool {
    let journal = self.journal.clone();
    self.sender.watch(move |sight| {
      if sight.output_end == Some("cancelled") {
        journal.signalled();
      }
    });
    self.leave();
    let sight = self.sender.sight();
    let cause = sight.cancel_cause.as_ref().map(ToString::to_string);
    sight.output_end == Some("cancelled") && cause.is_none_or(|cause| !cause.contains("the destructor"))
  }

  fn leave(&mut self) {
    self.receiver.act(Act::CancelWithoutCause);
    self.system.rest();
  }

  fn stop(&mut self) {
    self.system.materializer.shutdown();
    self.system.rest();
  }
}

/// An upstream whose cancellation is the last signal of the owner.
pub(crate) struct Upstream {
  cancelled: AtomicBool,
  journal: Journal,
}

impl Upstream {
  pub(crate) fn new(journal: &Journal) -> Self {
    Self { cancelled: AtomicBool::new(false), journal: journal.clone() }
  }
}

impl Subscription for Upstream {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.journal.signalled();
    self.cancelled.store(true, Ordering::SeqCst);
    Ok(())
  }
}

struct Reader(u64);

impl RingCursor for Reader {
  fn cursor(&self) -> u64 {
    self.0
  }

  fn set_cursor(&mut self, cursor: u64) {
    self.0 = cursor;
  }
}

/// Runs in the very call that resolves a future of the owner.
struct Resolved(Box<dyn Fn() + Send + Sync>);

impl Wake for Resolved {
  fn wake(self: Arc<Self>) {
    (self.0)();
  }
}

/// The resolution of `future` is the last signal if it `is_right`.
fn expect_resolution(journal: &Journal, future: impl Future, is_right: impl Fn() -> bool + Send + Sync + 'static) {
  let journal = journal.clone();
  let waker = Waker::from(Arc::new(Resolved(Box::new(move || {
    if is_right() {
      journal.signalled();
    }
  }))));
  let polled = pin!(future).poll(&mut Context::from_waker(&waker));
  assert!(polled.is_pending(), "the owner has ended before");
}

/// A subscriber that writes down its last signal and may hold a value of the user.
struct Quiet {
  heard: Arc<AtomicBool>,
  _held: Option<Marked>,
}

impl Subscriber<Marked> for Quiet {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: Marked) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    self.heard.store(true, Ordering::SeqCst);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.heard.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// An operator with the types of its two sides.
struct Typed<S, In, Out>(S, PhantomData<fn(In) -> Out>);

impl<S: FlowStage<Mat = NotUsed>, In: Send + 'static, Out: Send + 'static> TypedFlowStage for Typed<S, In, Out> {
  type In = In;
  type Out = Out;
}

impl<S: FlowStage<Mat = NotUsed>, In: Send + 'static, Out: Send + 'static> FlowStage for Typed<S, In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}

/// `prefixAndTail` with a prefix longer than the three values.
struct LongPrefix;

impl TypedFlowStage for LongPrefix {
  type In = Marked;
  type Out = (Vec<Marked>, SubSource<Marked>);
}

impl FlowStage for LongPrefix {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (timers, stage) = (cx.env().timers().expect("timers"), cx.stage_id().expect("a stage"));
    let stage =
      PrefixAndTailStage::<Marked>::new(4).build_stage_logic(stage, in_conn, out_conn, timers, cx.inherited())?;
    Ok((stage, NotUsed))
  }
}

/// Fills `owner` with `values`.
pub(crate) fn fill(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let with_seats = |fill: fn(Owner, Seats, &Journal) -> End, values| {
    let seats = Seats::new(values);
    let end = fill(owner, seats.clone(), journal);
    assert!(owner == Owner::SlidingSkips || seats.are_empty(), "{owner:?} did not get every value");
    end
  };
  match owner {
    | Owner::OutputElements
    | Owner::OutputParts
    | Owner::OutputFails
    | Owner::OutputAborts
    | Owner::OutputBadRequest
    | Owner::OutputCompletes
    | Owner::OutputDropped => output_boundary(owner, values, journal),
    | Owner::InputBoundary | Owner::InputDropped => input_boundary(owner, values, journal),
    | Owner::BoundedBuffer
    | Owner::FixedBuffer
    | Owner::BoundedBufferCancelled
    | Owner::FixedBufferCancelled
    | Owner::BufferDropsHead
    | Owner::BufferDropsTail => with_seats(buffer, values),
    | Owner::ActorRefSource => actor_ref_source(values, journal),
    | Owner::SourceQueue
    | Owner::SourceQueuePending
    | Owner::SourceQueueFails
    | Owner::SourceQueueDropsBuffer
    | Owner::SourceQueueDropsHead => source_queue(owner, values, journal),
    | Owner::BoundedQueue | Owner::BoundedQueueCancelled | Owner::BoundedQueueStopped => {
      bounded_queue(owner, values, journal)
    },
    | Owner::PartitionHub | Owner::PartitionConsumer | Owner::BroadcastHub => with_seats(hub, values),
    | Owner::MergeHub => with_seats(|_, seats, journal| merge_hub(&seats, journal), values),
    | Owner::TakeLast | Owner::TakeLastStopped | Owner::SinkQueue | Owner::BackpressureSink => with_seats(sink, values),
    | Owner::RecoverSource => {
      let (mut line, _) = Line::from(journal, Source::from_vec(values.into()));
      Box::new(move |_| {
        line.leave();
        true
      })
    },
    | Owner::RingDropped | Owner::RingReader => ring(owner, values),
    | _ => with_seats(operator, values),
  }
}

fn output_boundary(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let boundary = ActorOutputBoundary::<Marked>::new();
  let (heard, left) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
  let (leaves, log) = (left.clone(), journal.clone());
  let cancel = move |held: Option<Marked>| {
    move || {
      let _held = &held;
      log.signalled();
      leaves.store(true, Ordering::SeqCst);
    }
  };
  let demand = |held: Option<Marked>| {
    move |_| {
      let _held = &held;
    }
  };
  match (owner, values) {
    | (Owner::OutputParts | Owner::OutputDropped, [element, subscriber, hook]) => {
      boundary.set_signal_hooks(Arc::new(demand(Some(hook))), Arc::new(cancel(None)));
      boundary
        .subscribe(Arc::new(Quiet { heard: heard.clone(), _held: Some(subscriber) }))
        .expect("the only subscriber");
      boundary.offer_upstream(element);
    },
    | (Owner::OutputCompletes, [first, subscriber, second]) => {
      boundary.set_signal_hooks(Arc::new(demand(Some(first))), Arc::new(cancel(Some(second))));
      boundary
        .subscribe(Arc::new(Quiet { heard: heard.clone(), _held: Some(subscriber) }))
        .expect("the only subscriber");
    },
    | (_, values) => {
      boundary.set_signal_hooks(Arc::new(demand(None)), Arc::new(cancel(None)));
      boundary.subscribe(Arc::new(Quiet { heard: heard.clone(), _held: None })).expect("the only subscriber");
      values.into_iter().for_each(|value| boundary.offer_upstream(value));
    },
  }
  Box::new(move |failure| {
    match owner {
      | Owner::OutputFails => boundary.fail_upstream(failure.clone()),
      | Owner::OutputAborts => boundary.abort(failure.clone()),
      | Owner::OutputBadRequest => boundary.request_more(0),
      | Owner::OutputCompletes => boundary.complete_upstream(),
      | Owner::OutputDropped => {
        drop(boundary);
        return true;
      },
      | _ => {
        boundary.cancel_downstream();
        return left.load(Ordering::SeqCst);
      },
    }
    heard.load(Ordering::SeqCst)
  })
}

fn input_boundary(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let upstream = Arc::new(Upstream::new(journal));
  let mut boundary = BatchingActorInputBoundary::try_new(4).expect("a power of two");
  boundary.receive_subscribe(upstream.clone());
  values.into_iter().for_each(|value| boundary.receive_next(value).expect("room"));
  Box::new(move |_| {
    if owner == Owner::InputDropped {
      drop(boundary);
      return true;
    }
    boundary.cancel();
    upstream.cancelled.load(Ordering::SeqCst)
  })
}

fn buffer(owner: Owner, seats: Seats, journal: &Journal) -> End {
  let bounded = matches!(owner, Owner::BoundedBuffer | Owner::BoundedBufferCancelled);
  let size = if bounded { BOUNDED } else { PLAIN };
  let strategy = match owner {
    | Owner::BufferDropsHead => OverflowStrategy::DropHead,
    | Owner::BufferDropsTail => OverflowStrategy::DropTail,
    | _ => OverflowStrategy::DropBuffer,
  };
  let operator = seats.flow().via_stage(BufferStage::new(size, strategy)).via(counted());
  let mut line =
    Line::through(journal, operator, Attributes::none().and_attribute(MaxFixedBufferSizeAttribute::new(4)));
  (PLAIN..size).for_each(|number| line.send(number));
  line.send_three();
  let journal = journal.clone();
  Box::new(move |_| {
    match owner {
      | Owner::BoundedBufferCancelled | Owner::FixedBufferCancelled => return line.cancel(),
      | Owner::BufferDropsHead | Owner::BufferDropsTail => (0..PLAIN).for_each(|_| line.send(PLAIN)),
      | _ => {
        line.sender.watch(move |sight| {
          if sight.asked {
            journal.signalled();
          }
        });
        line.send(PLAIN);
      },
    }
    line.sender.sight().asked && line.receiver.sight().input_end.is_none()
  })
}

/// An actor that is a source in front of the receiver. A message with the text of the failure fails it.
fn actor_in_front_of(line: &mut Line, size: u32) -> ActorRef {
  let fails = FailureMatcher::new(|message| message.downcast_ref::<StreamError>().cloned());
  let stage = ActorRefSource::<Marked>::new(CompletionMatcher::empty(), fails, size, OverflowStrategy::DropBuffer);
  line.run(source_of(stage).via(counted()), Attributes::none())
}

fn actor_ref_source(values: [Marked; 3], journal: &Journal) -> End {
  let mut line = Line::new(journal);
  let actor = actor_in_front_of(&mut line, PLAIN);
  values.into_iter().for_each(|value| actor.tell(Message::new(value), actor.no_sender()));
  line.system.rest();
  let journal = journal.clone();
  Box::new(move |_| {
    line.receiver.watch(move |sight| {
      if sight.got == 1 {
        journal.signalled();
      }
    });
    actor.tell(Message::new(Marked::default()), actor.no_sender());
    line.system.rest();
    line.ask();
    line.receiver.sight().got == 1 && line.receiver.sight().input_end.is_none()
  })
}

fn source_queue(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let (size, strategy) = match owner {
    | Owner::SourceQueuePending => (1, OverflowStrategy::Backpressure),
    | Owner::SourceQueueDropsBuffer => (3, OverflowStrategy::DropBuffer),
    | Owner::SourceQueueDropsHead => (3, OverflowStrategy::DropHead),
    | _ => (3, OverflowStrategy::Backpressure),
  };
  let (mut line, queue) = Line::from(journal, source_of(QueueSourceStage::<Marked>::new(size, strategy, 3)));
  if owner == Owner::SourceQueuePending {
    drop(queue.offer(Marked::default()));
  }
  let offers = values.map(|value| queue.offer(value));
  line.system.rest();
  let (fails, end) = (owner == Owner::SourceQueueFails, queue.watch_completion());
  expect_resolution(journal, queue.watch_completion(), move || end.value().is_some_and(|end| end.is_err() == fails));
  Box::new(move |failure| {
    match owner {
      | Owner::SourceQueueFails => {
        queue.fail(failure.clone());
        line.system.rest();
        return line.receiver_heard(failure) && queue.watch_completion().value().is_some_and(|end| end.is_err());
      },
      | Owner::SourceQueueDropsBuffer | Owner::SourceQueueDropsHead => {
        let count = if owner == Owner::SourceQueueDropsHead { 3 } else { 1 };
        return (0..count).all(|_| {
          let offer = queue.offer(Marked::default());
          line.system.rest();
          matches!(offer.value(), Some(Ok(QueueOfferResult::Enqueued)))
        });
      },
      | _ => line.leave(),
    }
    let closed = |offer: &OfferFuture| matches!(offer.value(), Some(Ok(QueueOfferResult::QueueClosed)));
    let answered = owner != Owner::SourceQueuePending || offers.iter().all(closed);
    answered && queue.watch_completion().value().is_some_and(|end| end.is_ok())
  })
}

fn bounded_queue(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let (mut line, queue) = Line::from(journal, source_of(BoundedQueueStage::<Marked>::new(3)));
  values.into_iter().for_each(|value| assert!(matches!(queue.offer(value), QueueOfferResult::Enqueued)));
  Box::new(move |failure| {
    match owner {
      | Owner::BoundedQueueCancelled => line.leave(),
      | Owner::BoundedQueueStopped => line.stop(),
      | _ => {
        line.expect_failure(failure);
        queue.fail(failure.clone()).expect("a running queue");
        line.system.rest();
        return line.receiver_heard(failure);
      },
    }
    queue.is_completed()
  })
}

fn hub(owner: Owner, seats: Seats, journal: &Journal) -> End {
  let sink = match owner {
    | Owner::BroadcastHub => BroadcastHub::new(4).expect("a hub").sink(),
    | _ => {
      let partitioner = |consumers: usize, _: &Marked| Ok((consumers > 0).then_some(0));
      PartitionHub::new(partitioner, 0, 4).expect("a hub").sink()
    },
  };
  let (mut line, source) = Line::into(journal, seats.flow().to_mat(sink, Keep::right));
  if owner == Owner::PartitionConsumer {
    line.attach(&source, None);
  }
  line.send_three();
  Box::new(move |failure| {
    if owner == Owner::PartitionConsumer {
      line.leave();
    }
    line.sender.act(Act::Fail(failure.clone()));
    line.system.rest();
    line.attach(&source, Some(failure));
    let heard = line.receiver_heard(failure);
    drop(source);
    heard
  })
}

fn merge_hub(seats: &Seats, journal: &Journal) -> End {
  let (mut line, sink) = Line::from(journal, MergeHub::new(4).expect("a hub").source());
  line.source().via(seats.flow()).to(sink).run(&line.system.materializer).expect("a running producer");
  line.system.rest();
  line.send_three();
  Box::new(move |_| line.cancel())
}

fn sink(owner: Owner, seats: Seats, journal: &Journal) -> End {
  match owner {
    | Owner::SinkQueue => {
      let sink = seats.flow().to_mat(sink_of(QueueSinkStage::<Marked>::new(1)), Keep::right);
      let (mut line, queue) = Line::into(journal, sink);
      line.send_three();
      Box::new(move |_| {
        queue.cancel();
        line.system.rest();
        line.sender.sight().output_end == Some("cancelled")
      })
    },
    | Owner::BackpressureSink => {
      let mut line = Line::new(journal);
      let target = actor_in_front_of(&mut line, 8);
      let stage = ActorRefBackpressureSink::<Marked>::new(
        target,
        |_, value| Message::new(value),
        |_| Message::new(Marked::default()),
        Some(0_u32),
        Message::new(Marked::default()),
        Message::new,
      );
      line.source().via(seats.flow()).to(sink_of(stage)).run(&line.system.materializer).expect("a running stream");
      line.system.rest();
      line.send_three();
      Box::new(move |failure| line.fail(failure))
    },
    | _ => {
      let sink = seats.flow().to_mat(sink_of(TakeLastSink::<Marked>::new(3)), Keep::right);
      let (mut line, last) = Line::into(journal, sink);
      line.send_three();
      let value = last.clone();
      expect_resolution(journal, last.clone(), move || value.value().is_some_and(|value| value.is_err()));
      Box::new(move |failure| {
        if owner == Owner::TakeLastStopped {
          line.stop();
          return !last.is_completed();
        }
        line.sender.act(Act::Fail(failure.clone()));
        line.system.rest();
        matches!(last.take_value(), Some(Err(error)) if error.to_string() == failure.to_string())
      })
    },
  }
}

fn ring(owner: Owner, values: [Marked; 3]) -> End {
  let mut ring = ResizableMultiReaderRingBuffer::<Marked>::new(4, 4).expect("a ring");
  let mut readers = BTreeMap::from([(0_u32, Reader(0))]);
  readers.values_mut().for_each(|reader| ring.init_cursor(reader));
  values.into_iter().for_each(|value| assert!(ring.write(value, &mut readers)));
  Box::new(move |_| {
    if owner == Owner::RingReader {
      let reader = readers.remove(&0).expect("the reader");
      ring.on_cursor_removed(&reader, &mut readers);
      return ring.is_empty();
    }
    drop(ring);
    true
  })
}

/// The number of an answer that never comes.
const NEVER: u32 = 4;

/// The answer of an asynchronous operator.
type Answer = Pin<Box<dyn Future<Output = Result<Marked, StreamError>> + Send>>;

fn answer(seats: &Seats, number: u32) -> Answer {
  if number == NEVER {
    Box::pin(future::pending())
  } else {
    Box::pin(future::ready(Ok(seats.take(number))))
  }
}

/// An operator between the sender and the receiver.
fn operator(owner: Owner, seats: Seats, journal: &Journal) -> End {
  let three = NonZeroUsize::new(3).expect("three");
  let marked = seats.flow();
  let flow = match owner {
    | Owner::SlidingSkips => marked
      .via_stage(Typed(SlidingStage::<Marked>::new(1, 4), PhantomData::<fn(Marked) -> Vec<Marked>>))
      .via(counted()),
    | Owner::Sliding => marked
      .via_stage(Typed(SlidingStage::<Marked>::new(4, 1), PhantomData::<fn(Marked) -> Vec<Marked>>))
      .via(counted()),
    | Owner::GroupedWeighted => {
      let stage = GroupedWeightedStage::try_with_describe(100, |_: &Marked| 1, |_| String::new()).expect("a weight");
      marked.via_stage(stage).via(counted())
    },
    | Owner::GroupedAdjacent => {
      let stage = GroupedAdjacentByWeightedStage::new(|_: &Marked| 0_u32, 100, |_| 1);
      marked.via_stage(Typed(stage, PhantomData::<fn(Marked) -> Vec<Marked>>)).via(counted())
    },
    | Owner::FlatMapPrefix => {
      let stage = FlatMapPrefixStage::new(4, |_: Vec<Marked>| Ok(Flow::from_function(|value: Marked| value)));
      marked.via_stage(stage).via(counted())
    },
    | Owner::PrefixAndTail => marked.via_stage(LongPrefix).via(counted()),
    | Owner::Flatten => {
      let inner = Flow::from_function(move |number: u32| Source::single(number).via(seats.flow()));
      inner.via_stage(FlattenStage::merge(three)).via(counted())
    },
    | Owner::FlattenConcat => {
      let inner = Flow::from_function(move |number: u32| match number {
        | PLAIN => Source::never(),
        | _ => Source::<Marked, NotUsed>::failed(StreamError::from_error(seats.failure(number))),
      });
      let four = NonZeroUsize::new(4).expect("four");
      inner.via_stage(FlattenStage::concat(four)).via(counted())
    },
    | Owner::GroupBy | Owner::GroupByCompletes => {
      let stage = GroupByStage::new(3, move |number: &u32| Ok(seats.key(*number)));
      let groups = Flow::from_function(|number: u32| number).via_stage(stage);
      if owner == Owner::GroupBy {
        groups.via(counted())
      } else {
        let read = |group: SubSource<u32>| {
          Source::from_graph(GraphFragment::from_stage(SourceGraph(group, PhantomData::<fn(u32)>)))
        };
        groups.via(Flow::from_function(read)).via_stage(FlattenStage::merge(three)).via(counted())
      }
    },
    | Owner::MapAsync => {
      let stage = MapAsyncStage::new(4, move |number| Ok(answer(&seats, number))).expect("a parallelism");
      Flow::from_function(|number: u32| number).via_stage(stage).via(counted())
    },
    | Owner::MapAsyncUnordered => {
      let stage = MapAsyncUnorderedStage::new(4, move |number| Ok(answer(&seats, number))).expect("a parallelism");
      Flow::from_function(|number: u32| number).via_stage(stage).via(counted())
    },
    | _ => {
      let stage = MapAsyncPartitionedStage::new(
        4,
        PartitionOrder::Ordered,
        |number: &u32| Ok(*number),
        move |number, _| {
          let answer = answer(&seats, number);
          Ok(async move { answer.await.map(Some) })
        },
      );
      let stage = Typed(stage.expect("a parallelism"), PhantomData::<fn(u32) -> Marked>);
      Flow::from_function(|number: u32| number).via_stage(stage).via(counted())
    },
  };
  let mut line = Line::through(journal, flow, Attributes::none());
  line.ask();
  match owner {
    | Owner::MapAsync | Owner::MapAsyncPartitioned => {
      line.send(NEVER);
      line.send_three();
    },
    | Owner::MapAsyncUnordered | Owner::Flatten | Owner::FlattenConcat => {
      line.send(PLAIN);
      line.send_three();
    },
    | Owner::GroupBy | Owner::GroupByCompletes => {
      line.send(0);
      for number in 1..PLAIN {
        line.ask();
        line.send(number);
      }
    },
    | Owner::SlidingSkips => {
      line.send(PLAIN);
      line.ask();
      line.send(0);
      line.send(1);
    },
    | _ => line.send_three(),
  }
  Box::new(move |failure| match owner {
    | Owner::MapAsync
    | Owner::MapAsyncPartitioned
    | Owner::MapAsyncUnordered
    | Owner::Flatten
    | Owner::FlattenConcat => line.cancel(),
    | Owner::GroupByCompletes => {
      line.sender.act(Act::Complete);
      line.system.rest();
      line.receiver.sight().input_end == Some("completed")
    },
    | Owner::SlidingSkips => {
      line.send(2);
      line.send(PLAIN);
      line.receiver.sight().got == 2
    },
    | _ => line.fail(failure),
  })
}
