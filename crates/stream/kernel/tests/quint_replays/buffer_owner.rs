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
  future::Future,
  marker::PhantomData,
  num::NonZeroUsize,
  pin::pin,
  sync::{
    atomic::{AtomicBool, AtomicU32, Ordering},
    Arc,
  },
  task::{Context, Wake, Waker},
};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSink, ActorRefSource, CompletionMatcher, FailureMatcher},
  async_time::FlowWithContext,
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

#[cfg(feature = "blocking-api")]
use super::async_owner::ask;
use super::{
  abandoned_owner::abandoned,
  async_owner::{map_async, NEVER},
  marked_value::{Journal, Marked, Seats},
  port_user::{Act, PortUser, Sight},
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
  /// The same with a `BoundedBuffer`.
  BoundedBufferDropsTail,
  ActorRefDropsTail,
  SourceQueuePending,
  SourceQueueFails,
  SourceQueuePendingFails,
  SourceQueueDropsBuffer,
  SourceQueueDropsHead,
  SourceQueueDropsTail,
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
  /// `groupBy` with the first element of a substream, and one more with its key.
  GroupByHeld,
  /// `groupBy` whose three substreams nobody reads. Each still has the element that opened it.
  GroupByUnread,
  /// The same with the keys, which wait for the subscription timeout.
  GroupByBooked,
  /// `groupBy` whose three substreams have ended, with the keys that it does not open again.
  GroupByRetired,
  /// `groupBy` with two open substreams, whose handlers have a key and an element, and a key.
  GroupByHandlers,
  /// `groupBy` with three open substreams and the keys of their handlers, stopped with its materializer.
  GroupByStopped,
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
  /// `mapAsyncUnordered` with three answers that are still to come.
  MapAsyncUnorderedRunning,
  /// `mapAsyncPartitioned` with a key and two answers that are still to come.
  MapAsyncPartitionedRunning,
  /// `ask` with three replies behind one that never comes. It needs the feature `blocking-api`.
  Ask,
  /// `grouped` of a flow with context, with three elements.
  GroupedElements,
  /// The same with three contexts.
  GroupedContexts,
  RingDropped,
  RingReader,
  /// The stack of a traversal with three materialized values, in front of a stage that cannot be created.
  MatValueStack,
  /// The same with the values in the slots of a graph builder.
  MatSlots,
  /// A stage whose creation fails behind the handlers of its three inlets.
  StageInHandlers,
  /// The same with three outlets.
  StageOutHandlers,
  /// `IterableSource` that nobody runs.
  IterableDropped,
}

/// Lets the owner go, by the given failure where it fails. Returns whether it gave its last signal: the promise, the
/// hook, or the end of the stream.
pub(crate) type End = Box<dyn FnOnce(&StreamError) -> bool>;

pub(crate) struct SourceGraph<S, T>(pub(crate) S, pub(crate) PhantomData<fn(T)>);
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

pub(crate) fn source_of<S: SourceStage>(stage: S) -> Source<Marked, S::Mat> {
  Source::from_graph(GraphFragment::from_stage(SourceGraph(stage, PhantomData::<fn(Marked)>)))
}

pub(crate) fn sink_of<S: SinkStage, T: Send + 'static>(stage: S) -> Sink<T, S::Mat> {
  Sink::from_graph(GraphFragment::from_stage(SinkGraph(stage, PhantomData::<fn(T)>)))
}

/// Lets an element go in front of the receiver, which counts it only.
pub(crate) fn counted<T: Send + 'static>() -> Flow<T, u32, NotUsed> {
  Flow::from_function(|element: T| {
    drop(element);
    0
  })
}

/// A running stream between a sender and a receiver that do only what a test says.
pub(crate) struct Line {
  pub(crate) system: RestingSystem,
  pub(crate) sender: PortUser,
  pub(crate) receiver: PortUser,
  pub(crate) journal: Journal,
}

impl Line {
  pub(crate) fn new(journal: &Journal) -> Self {
    let (sender, receiver) = (PortUser::default(), PortUser::default());
    Self { system: RestingSystem::on_this_thread(), sender, receiver, journal: journal.clone() }
  }

  pub(crate) fn source(&self) -> Source<u32, NotUsed> {
    Source::from_graph(GraphFragment::from_stage(self.sender.clone().stage((0, 1), |stage| Outlet::new(stage, 0))))
  }

  fn sink(&self) -> Sink<u32, NotUsed> {
    Sink::from_graph(GraphFragment::from_stage(self.receiver.clone().stage((1, 0), |stage| Inlet::new(stage, 0))))
  }

  pub(crate) fn run<M: Send + 'static>(&mut self, source: Source<u32, M>, attributes: Attributes) -> M {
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
    let failure = failure.to_string();
    self.expect(&self.receiver, move |sight| sight.failure.as_ref().is_some_and(|heard| heard.to_string() == failure));
  }

  /// The cancellation that the sender hears is the last signal.
  fn expect_cancel(&self) {
    self.expect(&self.sender, |sight| sight.output_end == Some("cancelled"));
  }

  /// The next thing that `user` sees is the last signal if it `is_right`.
  fn expect(&self, user: &PortUser, is_right: impl Fn(&Sight) -> bool + Send + 'static) {
    let journal = self.journal.clone();
    user.watch(move |sight| {
      if is_right(sight) {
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
  pub(crate) fn into<M: Send + 'static>(journal: &Journal, sink: Sink<u32, M>) -> (Self, M) {
    let mut line = Self::new(journal);
    let mat = line.source().to_mat(sink, Keep::right).run(&line.system.materializer).expect("a running stream");
    line.system.rest();
    (line, mat)
  }

  /// Runs `source` in front of the receiver.
  pub(crate) fn from<M: Send + 'static>(journal: &Journal, source: Source<Marked, M>) -> (Self, M) {
    let mut line = Self::new(journal);
    let mat = line.run(source.via(counted()), Attributes::none());
    (line, mat)
  }

  pub(crate) fn send(&mut self, number: u32) {
    assert!(self.sender.sight().asked, "the operator has room for {number}");
    self.sender.act(Act::Give(number));
    self.system.rest();
  }

  fn send_all(&mut self, numbers: impl IntoIterator<Item = u32>) {
    numbers.into_iter().for_each(|number| self.send(number));
  }

  fn send_three(&mut self) {
    self.send_all(0..PLAIN);
  }

  pub(crate) fn ask(&mut self) {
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
    self.expect_cancel();
    self.leave();
    let sight = self.sender.sight();
    let cause = sight.cancel_cause.as_ref().map(ToString::to_string);
    sight.output_end == Some("cancelled") && cause.is_none_or(|cause| !cause.contains("the destructor"))
  }

  pub(crate) fn leave(&mut self) {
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
  journal: Journal,
  /// Its last signal is the completion, and not a failure.
  completes: bool,
  _held: Option<Marked>,
}

impl Quiet {
  fn hear(&self, completion: bool) {
    if completion == self.completes {
      self.journal.signalled();
      self.heard.store(true, Ordering::SeqCst);
    }
  }
}

impl Subscriber<Marked> for Quiet {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: Marked) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    self.hear(false);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.hear(true);
    Ok(())
  }
}

/// An operator with the types of its two sides.
pub(crate) struct Typed<S, In, Out>(pub(crate) S, pub(crate) PhantomData<fn(In) -> Out>);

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
    let one_by_one = matches!(owner, Owner::SlidingSkips | Owner::BufferDropsTail | Owner::BoundedBufferDropsTail);
    assert!(one_by_one || seats.are_empty(), "{owner:?} did not get every value");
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
    | Owner::BufferDropsTail
    | Owner::BoundedBufferDropsTail => with_seats(buffer, values),
    | Owner::ActorRefSource | Owner::ActorRefDropsTail => actor_ref_source(owner, values, journal),
    | Owner::SourceQueue
    | Owner::SourceQueuePending
    | Owner::SourceQueueFails
    | Owner::SourceQueuePendingFails
    | Owner::SourceQueueDropsBuffer
    | Owner::SourceQueueDropsHead
    | Owner::SourceQueueDropsTail => source_queue(owner, values, journal),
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
    | Owner::MatValueStack
    | Owner::MatSlots
    | Owner::StageInHandlers
    | Owner::StageOutHandlers
    | Owner::IterableDropped => abandoned(owner, values, journal),
    | _ => with_seats(operator, values),
  }
}

fn output_boundary(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let boundary = ActorOutputBoundary::<Marked>::new();
  let (heard, left) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
  // A bad request fails the subscriber, and that is its last signal. The upstream is cancelled beside it.
  let (leaves, log) = (left.clone(), (owner != Owner::OutputBadRequest).then(|| journal.clone()));
  let cancel = move |held: Option<Marked>| {
    move || {
      let _held = &held;
      log.iter().for_each(Journal::signalled);
      leaves.store(true, Ordering::SeqCst);
    }
  };
  let demand = |held: Option<Marked>| {
    move |_| {
      let _held = &held;
    }
  };
  let quiet = |held| {
    let (heard, completes) = (heard.clone(), owner == Owner::OutputCompletes);
    Arc::new(Quiet { heard, journal: journal.clone(), completes, _held: held })
  };
  match (owner, values) {
    | (Owner::OutputParts | Owner::OutputDropped, [element, subscriber, hook]) => {
      boundary.set_signal_hooks(Arc::new(demand(Some(hook))), Arc::new(cancel(None)));
      boundary.subscribe(quiet(Some(subscriber))).expect("the only subscriber");
      boundary.offer_upstream(element);
    },
    | (Owner::OutputCompletes, [first, second, subscriber]) => {
      boundary.set_signal_hooks(Arc::new(demand(Some(first))), Arc::new(cancel(Some(second))));
      boundary.subscribe(quiet(Some(subscriber))).expect("the only subscriber");
    },
    | (_, values) => {
      boundary.set_signal_hooks(Arc::new(demand(None)), Arc::new(cancel(None)));
      boundary.subscribe(quiet(None)).expect("the only subscriber");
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
  let bounded = matches!(owner, Owner::BoundedBuffer | Owner::BoundedBufferCancelled | Owner::BoundedBufferDropsTail);
  // Each of the three is the tail for a while.
  let tails = matches!(owner, Owner::BufferDropsTail | Owner::BoundedBufferDropsTail);
  let size = if bounded { BOUNDED } else { PLAIN };
  let strategy = match owner {
    | Owner::BufferDropsHead => OverflowStrategy::DropHead,
    | _ if tails => OverflowStrategy::DropTail,
    | _ => OverflowStrategy::DropBuffer,
  };
  let operator = seats.flow().via_stage(BufferStage::new(size, strategy)).via(counted());
  let mut line =
    Line::through(journal, operator, Attributes::none().and_attribute(MaxFixedBufferSizeAttribute::new(4)));
  if tails {
    line.send_all((1..size).map(|_| PLAIN));
    line.send(0);
  } else {
    line.send_all(PLAIN..size);
    line.send_three();
  }
  Box::new(move |_| {
    match owner {
      | Owner::BoundedBufferCancelled | Owner::FixedBufferCancelled => return line.cancel(),
      | Owner::BufferDropsHead => line.send_all([PLAIN, PLAIN]),
      | _ if tails => line.send_all([1, 2]),
      | _ => {},
    }
    line.expect(&line.sender, |sight| sight.asked);
    line.send(PLAIN);
    line.sender.sight().asked && line.receiver.sight().input_end.is_none()
  })
}

/// An actor that is a source in front of the receiver. A message with the text of the failure fails it.
fn actor_in_front_of(line: &mut Line, size: u32, strategy: OverflowStrategy) -> ActorRef {
  let fails = FailureMatcher::new(|message| message.downcast_ref::<StreamError>().cloned());
  let stage = ActorRefSource::<Marked>::new(CompletionMatcher::empty(), fails, size, strategy);
  line.run(source_of(stage).via(counted()), Attributes::none())
}

fn actor_ref_source(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let mut line = Line::new(journal);
  let (strategy, held, later) = overflows(owner, values);
  let actor = actor_in_front_of(&mut line, PLAIN, strategy);
  held.into_iter().for_each(|value| actor.tell(Message::new(value), actor.no_sender()));
  line.system.rest();
  Box::new(move |_| {
    line.expect(&line.receiver, |sight| sight.got == 1);
    later.into_iter().for_each(|value| actor.tell(Message::new(value), actor.no_sender()));
    line.system.rest();
    line.ask();
    line.receiver.sight().got == 1 && line.receiver.sight().input_end.is_none()
  })
}

/// How a source with room for three elements lets go of `values`: the elements that fill it, and those that overflow.
fn overflows(owner: Owner, values: [Marked; 3]) -> (OverflowStrategy, Vec<Marked>, Vec<Marked>) {
  let plain = Marked::default;
  match owner {
    | Owner::ActorRefDropsTail | Owner::SourceQueueDropsTail => {
      let [first, second, third] = values;
      (OverflowStrategy::DropTail, vec![plain(), plain(), first], vec![second, third, plain()])
    },
    | Owner::SourceQueueDropsHead => (OverflowStrategy::DropHead, values.into(), vec![plain(), plain(), plain()]),
    | Owner::ActorRefSource | Owner::SourceQueueDropsBuffer => {
      (OverflowStrategy::DropBuffer, values.into(), vec![plain()])
    },
    | _ => (OverflowStrategy::Backpressure, values.into(), Vec::new()),
  }
}

fn source_queue(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let pending = matches!(owner, Owner::SourceQueuePending | Owner::SourceQueuePendingFails);
  let size = if pending { 1 } else { 3 };
  let (strategy, held, later) = overflows(owner, values);
  let (mut line, queue) = Line::from(journal, source_of(QueueSourceStage::<Marked>::new(size, strategy, 3)));
  if pending {
    drop(queue.offer(Marked::default()));
  }
  let offers = Vec::from_iter(held.into_iter().map(|value| queue.offer(value)));
  line.system.rest();
  let end = queue.watch_completion();
  if matches!(owner, Owner::SourceQueue | Owner::SourceQueuePending) {
    expect_resolution(journal, queue.watch_completion(), move || end.value().is_some_and(|end| end.is_ok()));
  }
  Box::new(move |failure| {
    match owner {
      | Owner::SourceQueueFails | Owner::SourceQueuePendingFails => {
        line.expect_failure(failure);
        queue.fail(failure.clone());
        line.system.rest();
        return line.receiver_heard(failure) && queue.watch_completion().value().is_some_and(|end| end.is_err());
      },
      | Owner::SourceQueueDropsBuffer | Owner::SourceQueueDropsHead | Owner::SourceQueueDropsTail => {
        let last = later.len();
        return later.into_iter().zip(1..).all(|(value, number)| {
          let mut offer = queue.offer(value);
          if number == last {
            expect_resolution(&line.journal, &mut offer, || true);
          }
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
        line.expect_cancel();
        queue.cancel();
        line.system.rest();
        line.sender.sight().output_end == Some("cancelled")
      })
    },
    | Owner::BackpressureSink => {
      let mut line = Line::new(journal);
      let target = actor_in_front_of(&mut line, 8, OverflowStrategy::DropBuffer);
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

/// An operator between the sender and the receiver.
fn operator(owner: Owner, seats: Seats, journal: &Journal) -> End {
  let mut line = Line::new(journal);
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
    | Owner::GroupByHeld => {
      // The first element opens a substream. The other one has to wait for it, and has the key with a value.
      let (keys, opened) = (seats.clone(), AtomicBool::new(false));
      let key = move |_: &Marked| Ok(keys.first_key(0, if opened.swap(true, Ordering::SeqCst) { 1 } else { PLAIN }));
      let elements = Flow::from_function(move |number: u32| seats.take(2 * number));
      elements.via_stage(GroupByStage::new(3, key)).via(counted())
    },
    | Owner::GroupByHandlers => {
      let (keys, opened) = (seats.clone(), AtomicU32::new(0));
      let key = move |_: &Marked| Ok(keys.key(2 * opened.fetch_add(1, Ordering::SeqCst), 0));
      let elements = Flow::from_function(move |number: u32| seats.take(if number == 0 { 1 } else { PLAIN }));
      elements.via_stage(GroupByStage::new(3, key)).via(counted())
    },
    | Owner::GroupByUnread => {
      let keys = AtomicU32::new(0);
      marked.via_stage(GroupByStage::new(3, move |_: &Marked| Ok(keys.fetch_add(1, Ordering::SeqCst)))).via(counted())
    },
    | Owner::GroupBy
    | Owner::GroupByBooked
    | Owner::GroupByCompletes
    | Owner::GroupByRetired
    | Owner::GroupByStopped => {
      // The stage clones the key for the handler of the substream, for the map of the open ones, and when it retires it.
      let stage = GroupByStage::new(3, move |number: &u32| match owner {
        | Owner::GroupByBooked => Ok(seats.first_key(*number, *number)),
        | Owner::GroupByRetired => Ok(seats.key(*number, 2)),
        | Owner::GroupByStopped => Ok(seats.key(*number, 0)),
        | _ => Ok(seats.key(*number, 1)),
      });
      let groups = Flow::from_function(|number: u32| number).via_stage(stage);
      let read = move |group: SubSource<u32>| {
        let group = Source::from_graph(GraphFragment::from_stage(SourceGraph(group, PhantomData::<fn(u32)>)));
        if owner == Owner::GroupByRetired {
          group.take(1)
        } else {
          group
        }
      };
      match owner {
        | Owner::GroupByCompletes | Owner::GroupByRetired => {
          groups.via(Flow::from_function(read)).via_stage(FlattenStage::merge(three)).via(counted())
        },
        | _ => groups.via(counted()),
      }
    },
    | Owner::GroupedElements | Owner::GroupedContexts => {
      let pairs = Flow::from_function(move |number: u32| match owner {
        | Owner::GroupedElements => (seats.take(number), Marked::default()),
        | _ => (Marked::default(), seats.take(number)),
      });
      pairs.via(FlowWithContext::identity().grouped(4).as_flow()).via(counted())
    },
    #[cfg(feature = "blocking-api")]
    | Owner::Ask => ask(&mut line.system, seats),
    | _ => map_async(owner, seats),
  };
  line.run(line.source().via(flow), Attributes::none());
  line.ask();
  match owner {
    | Owner::MapAsync | Owner::MapAsyncPartitioned | Owner::Ask => {
      line.send(NEVER);
      line.send_three();
    },
    | Owner::MapAsyncUnordered | Owner::Flatten | Owner::FlattenConcat => {
      line.send(PLAIN);
      line.send_three();
    },
    | Owner::GroupBy
    | Owner::GroupByUnread
    | Owner::GroupByBooked
    | Owner::GroupByCompletes
    | Owner::GroupByRetired
    | Owner::GroupByHandlers
    | Owner::GroupByStopped => {
      line.send(0);
      for number in 1..PLAIN {
        line.ask();
        line.send(number);
      }
    },
    | Owner::GroupByHeld => {
      line.send(0);
      line.ask();
      line.send(1);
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
    | Owner::Ask
    | Owner::MapAsyncUnordered
    | Owner::MapAsyncUnorderedRunning
    | Owner::MapAsyncPartitionedRunning
    | Owner::Flatten
    | Owner::FlattenConcat => line.cancel(),
    | Owner::GroupByCompletes => {
      line.expect(&line.receiver, |sight| sight.input_end == Some("completed"));
      line.sender.act(Act::Complete);
      line.system.rest();
      line.receiver.sight().input_end == Some("completed")
    },
    | Owner::GroupByStopped => {
      line.stop();
      true
    },
    | Owner::SlidingSkips => {
      line.expect(&line.receiver, |sight| sight.got == 2);
      line.send(2);
      line.send(PLAIN);
      line.receiver.sight().got == 2
    },
    | _ => line.fail(failure),
  })
}
