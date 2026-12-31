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

//! Stages with one input that hold values of the user (`releasing_stages.rs`).

use std::{
  collections::VecDeque,
  future::{self, Future},
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_map::ScanAsyncStage,
  async_time::{
    throttle::{ThrottleMode, ThrottleStage},
    RetryFlow,
  },
  dsl::{Flow, Sink},
  error::StreamError,
  flow_control::monitor::MonitorFlow,
  graph_ops::{Detacher, GraphFlow, GraphFragment, GraphStage},
  operators::{
    basic_sources_sinks::SinkValue, lazy_future_unfold::EagerFutureSink, AccumulateStage, SinkStage, TypedFlowStage,
  },
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};

use super::{
  brittle_value::{Brittle, Value, PLAIN},
  port_user::Act,
  releasing_stages::Moves,
  single_value_release_mbt_test::Signal,
  single_value_stages::{failure, supervised, Stream},
};

const SECOND: Duration = Duration::from_secs(1);

pub(crate) fn through<S: TypedFlowStage<In = Brittle>>(stage: S) -> Flow<Brittle, S::Out, NotUsed>
where
  S::Out: Send + 'static,
{
  Flow::from_function(|element| element).via_stage(stage)
}

/// The next element makes the stage let go.
fn next_element(number: u32) -> Moves {
  Moves::new(move |stream| stream.send(Act::Give(number)), |stream| stream.signal(0))
}

/// The first receiver got the element `number`, unless its stream failed.
fn element(stream: &Stream, number: usize) -> Signal {
  let sight = stream.receivers[0].sight();
  match &sight.failure {
    | Some(error) => Signal::of(error),
    | None if sight.got == number => Signal::Element,
    | None => Signal::Unheard,
  }
}

fn collect(stream: &mut Stream) -> SinkValue<Vec<Brittle>> {
  let graph = stream.source().to_mat(Sink::seq(), Keep::right);
  let collected = stream.run(&graph);
  for number in [1, 2, 3] {
    stream.send(Act::Give(number));
  }
  collected
}

fn result(collected: &SinkValue<Vec<Brittle>>) -> Signal {
  match collected.take_value() {
    | Some(Err(error)) => Signal::of(&error),
    | Some(Ok(values)) => panic!("the sink completed with {values:?}"),
    | None => Signal::Unheard,
  }
}

pub(crate) fn seq_fails(stream: &mut Stream) -> Moves {
  let collected = collect(stream);
  Moves::new(|stream| stream.send(Act::Fail(failure())), move |_| result(&collected))
}

pub(crate) fn seq_stops(stream: &mut Stream) -> Moves {
  let collected = collect(stream);
  Moves::new(Stream::stop, move |_| result(&collected))
}

pub(crate) fn seq_unread(stream: &mut Stream) -> Moves {
  drop(collect(stream));
  Moves::new(|stream| stream.send(Act::Complete), |_| Signal::Unheard)
}

/// The sink fails with one element, and nobody reads the failure.
fn fails_unread<That>(stream: &mut Stream) -> Moves
where
  That: Default + Extend<Brittle> + Send + 'static,
{
  let graph = stream.source().to_mat(Sink::<Brittle, SinkValue<That>>::collection(), Keep::right);
  drop(stream.run(&graph));
  stream.send(Act::Give(1));
  let error = stream.journal.error(Value::Second);
  Moves::new(|stream| stream.send(Act::Fail(error)), |_| Signal::Unheard)
}

pub(crate) fn seq_fails_unread(stream: &mut Stream) -> Moves {
  fails_unread::<Vec<Brittle>>(stream)
}

pub(crate) fn queue_fails_unread(stream: &mut Stream) -> Moves {
  fails_unread::<VecDeque<Brittle>>(stream)
}

/// Reads the collection as soon as it is there, and lets go of its handle.
struct ReadsAtOnce(Mutex<Option<SinkValue<Vec<Brittle>>>>);

impl Wake for ReadsAtOnce {
  fn wake(self: Arc<Self>) {
    let collected = self.0.lock().expect("the handle").take().expect("one completion");
    drop(collected.value());
  }
}

/// The sink has the last handle of a collection that somebody has read.
pub(crate) fn seq_read_at_once(stream: &mut Stream) -> Moves {
  let mut collected = collect(stream);
  let reader = Arc::new(ReadsAtOnce(Mutex::new(Some(collected.clone()))));
  assert!(Pin::new(&mut collected).poll(&mut Context::from_waker(&Waker::from(reader))).is_pending());
  Moves::new(|stream| stream.send(Act::Complete), |_| Signal::Unheard)
}

/// A stateful map whose closing function returns the first value.
fn run_stateful_map(stream: &mut Stream) {
  let journal = stream.journal.clone();
  let close = move |()| Some(journal.value(Value::First));
  stream.run_through(through(AccumulateStage::stateful_map(|| (), |(), element: Brittle| element, close)));
}

/// The closing function leaves an element, and nobody asks for it.
pub(crate) fn stateful_map_with_tail_and_error(stream: &mut Stream) -> Moves {
  run_stateful_map(stream);
  let error = stream.journal.error(Value::Second);
  stream.send(Act::Fail(error));
  Moves::new(|stream| stream.receive(0, Act::CancelWithoutCause), |_| Signal::Unheard)
}

pub(crate) fn stateful_map_leaves(stream: &mut Stream) -> Moves {
  run_stateful_map(stream);
  Moves::new(|stream| stream.receive(0, Act::CancelWithoutCause), |stream| stream.signal(0))
}

pub(crate) fn stateful_map_resumes(stream: &mut Stream) -> Moves {
  let journal = stream.journal.clone();
  let refuse = move |(): &mut (), _: Brittle| Err::<Brittle, _>(journal.error(Value::First));
  let stage = AccumulateStage::try_stateful_map(|| Ok(()), refuse, |()| Ok(None));
  stream.run_through(through(stage).add_attributes(supervised(SupervisionDecider::resuming())));
  stream.receive(0, Act::Ask);
  next_element(PLAIN)
}

/// The first value is the state, and the function fails with the second one.
pub(crate) fn reduce_restarts(stream: &mut Stream) -> Moves {
  let journal = stream.journal.clone();
  let stage = AccumulateStage::try_reduce(move |_: &mut Brittle, _| Err(journal.error(Value::Second)));
  stream.run_through(through(stage).add_attributes(supervised(SupervisionDecider::restarting())));
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(1));
  next_element(PLAIN)
}

pub(crate) fn detacher_fails(stream: &mut Stream) -> Moves {
  stream.run_through(Flow::from_graph(GraphFragment::from_stage(Detacher::new())));
  stream.send(Act::Give(1));
  Moves::new(|stream| stream.send(Act::Fail(failure())), |stream| stream.signal(0))
}

pub(crate) fn count_counts(stream: &mut Stream) -> Moves {
  let graph = stream.source().to_mat(Sink::count(), Keep::right);
  drop(stream.run(&graph));
  next_element(1)
}

fn run_throttle(
  stream: &mut Stream,
  decider: SupervisionDecider,
  error: impl Fn() -> StreamError + Send + Sync + 'static,
) {
  let cost = move |_: &Brittle| Err(error());
  let stage = ThrottleStage::new(1, SECOND, 1, cost, ThrottleMode::Shaping).expect("a rate");
  stream.run_through(through(stage).add_attributes(supervised(decider)));
  stream.receive(0, Act::Ask);
}

pub(crate) fn throttle_resumes(stream: &mut Stream) -> Moves {
  let journal = stream.journal.clone();
  run_throttle(stream, SupervisionDecider::resuming(), move || journal.error(Value::Second));
  next_element(1)
}

pub(crate) fn throttle_stops(stream: &mut Stream) -> Moves {
  run_throttle(stream, SupervisionDecider::stopping(), failure);
  next_element(1)
}

pub(crate) fn throttle_enforces(stream: &mut Stream) -> Moves {
  let stage = ThrottleStage::per_element(1, 100 * SECOND, 1, ThrottleMode::Enforcing).expect("a rate");
  stream.run_through(through(stage));
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(PLAIN));
  stream.receive(0, Act::Ask);
  next_element(1)
}

/// The monitor keeps the first value until it sees the next one.
pub(crate) fn monitor_goes_on(stream: &mut Stream) -> Moves {
  let monitor = stream.run_through(
    Flow::from_function(|element| element)
      .via_mat(Flow::from_graph(GraphFlow::from_flow_stage(MonitorFlow::new())), Keep::right),
  );
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(1));
  stream.receive(0, Act::Ask);
  Moves::new(
    |stream| stream.send(Act::Give(PLAIN)),
    move |stream| {
      let _monitor = &monitor;
      element(stream, 2)
    },
  )
}

/// A completed future that keeps a value of the user until it is dropped.
struct Keeps {
  result: Option<Result<Option<Brittle>, StreamError>>,
  #[expect(dead_code, reason = "only its destructor matters")]
  kept: Brittle,
}

impl Future for Keeps {
  type Output = Result<Option<Brittle>, StreamError>;

  fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Ready(self.result.take().expect("one poll"))
  }
}

/// The first future has made `current` the current value. The next future has `result` and keeps `kept`.
fn scan(
  stream: &mut Stream,
  decider: SupervisionDecider,
  current: Brittle,
  result: Result<Option<Brittle>, StreamError>,
  kept: Brittle,
) {
  let plain = stream.journal.numbered(PLAIN);
  let futures = Mutex::new(VecDeque::from([
    Keeps { result: Some(Ok(Some(current))), kept: plain.clone() },
    Keeps { result: Some(result), kept },
  ]));
  let next = move |_, _: Brittle| Ok(futures.lock().expect("futures").pop_front().expect("two elements"));
  stream.run_through(through(ScanAsyncStage::new_optional(plain, next)).add_attributes(supervised(decider)));
  stream.receive(0, Act::Ask);
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(PLAIN));
  stream.receive(0, Act::Ask);
}

/// The receiver gets the result after the zero and the second value.
pub(crate) fn scan_completes(stream: &mut Stream) -> Moves {
  let [first, second, plain] = [1, 2, PLAIN].map(|number| stream.journal.numbered(number));
  scan(stream, SupervisionDecider::stopping(), second, Ok(Some(plain)), first);
  Moves::new(|stream| stream.send(Act::Give(PLAIN)), |stream| element(stream, 3))
}

pub(crate) fn scan_resumes(stream: &mut Stream) -> Moves {
  let (plain, error) = (stream.journal.numbered(PLAIN), stream.journal.error(Value::First));
  scan(stream, SupervisionDecider::resuming(), plain.clone(), Err(error), plain);
  next_element(PLAIN)
}

pub(crate) fn scan_restarts(stream: &mut Stream) -> Moves {
  let [first, plain] = [1, PLAIN].map(|number| stream.journal.numbered(number));
  let error = stream.journal.error(Value::Second);
  scan(stream, SupervisionDecider::restarting(), first, Err(error), plain);
  next_element(PLAIN)
}

/// An element whose clones are values of their own.
struct Copied {
  #[expect(dead_code, reason = "only its destructor matters")]
  value: Brittle,
  clones: Arc<Mutex<VecDeque<Brittle>>>,
}

impl Copied {
  /// No clone of the element is a value that somebody watches when `clones` is empty.
  fn new(value: Brittle, clones: impl Into<VecDeque<Brittle>>) -> Self {
    Self { value, clones: Arc::new(Mutex::new(clones.into())) }
  }
}

impl Clone for Copied {
  fn clone(&self) -> Self {
    let value = self.clones.lock().expect("clones").pop_front().unwrap_or(Brittle::PLAIN);
    Self { value, clones: self.clones.clone() }
  }
}

fn run_retry(
  stream: &mut Stream,
  clones: Vec<Brittle>,
  inner: Flow<Copied, Brittle, NotUsed>,
  again: impl Fn(&Copied, &Brittle) -> Option<Copied> + Send + Sync + 'static,
) {
  let clones = Mutex::new(clones);
  let copied = move |value| Copied::new(value, mem::take(&mut *clones.lock().expect("clones")));
  let retry = RetryFlow::with_backoff(SECOND, SECOND, 0.0, 3, inner, again);
  let graph = stream.source().via(Flow::from_function(copied)).via(retry).to(stream.sink::<Brittle>(0));
  stream.run(&graph);
  stream.receive(0, Act::Ask);
}

/// The first value is the element that the stage keeps for another try.
pub(crate) fn retry_is_done(stream: &mut Stream) -> Moves {
  let first = stream.journal.value(Value::First);
  run_retry(stream, vec![first], Flow::from_function(|_: Copied| Brittle::PLAIN), |_, _| None);
  Moves::new(|stream| stream.send(Act::Give(PLAIN)), |stream| element(stream, 1))
}

/// The stage keeps the first value for another try, compares the second one with the result, and drops the result,
/// which is the third one.
pub(crate) fn retry_tries_again(stream: &mut Stream) -> Moves {
  let [first, second, third] = [1, 2, 3].map(|number| stream.journal.numbered(number));
  let results = Mutex::new(Some(third));
  let inner = Flow::from_function(move |_: Copied| results.lock().expect("results").take().unwrap_or(Brittle::PLAIN));
  let tried = Mutex::new(false);
  let again = move |_: &Copied, _: &Brittle| {
    let tried = mem::replace(&mut *tried.lock().expect("tried"), true);
    (!tried).then(|| Copied::new(Brittle::PLAIN, []))
  };
  run_retry(stream, vec![first, second], inner, again);
  Moves::new(
    |stream| {
      stream.send(Act::Give(PLAIN));
      stream.system.advance(SECOND + Duration::from_millis(50));
    },
    |stream| element(stream, 1),
  )
}

/// The inner flow makes two results of one element.
pub(crate) fn retry_gets_a_second_result(stream: &mut Stream) -> Moves {
  let results = Mutex::new(vec![Brittle::PLAIN, stream.journal.value(Value::First)]);
  let inner = Flow::from_function(|element: Copied| element)
    .map_concat(move |_| mem::take(&mut *results.lock().expect("results")));
  run_retry(stream, Vec::new(), inner, |_, _| None);
  stream.send(Act::Give(PLAIN));
  Moves::new(|stream| stream.receive(0, Act::Ask), |stream| stream.signal(0))
}

/// The real stage as a graph. Only the crate itself can make a sink of a stage that is no graph.
struct EagerSink(EagerFutureSink<Brittle, NotUsed>);

impl GraphStage for EagerSink {
  type Mat = SinkValue<NotUsed>;
  type Shape = Inlet<Brittle>;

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
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(inlets[0], cx)
  }
}

/// The sink of the future has not asked for an element yet. The upstream hears why the stage has failed.
pub(crate) fn eager_sink_gets_an_early_element(stream: &mut Stream) -> Moves {
  let inner = stream.sink::<Brittle>(0);
  let eager = EagerSink(EagerFutureSink::new(move || Box::pin(future::ready(Ok(inner.clone())))));
  let graph = stream.source().to_mat(Sink::from_graph(GraphFragment::from_stage(eager)), Keep::right);
  drop(stream.run(&graph));
  Moves::new(
    |stream| stream.send(Act::Give(1)),
    |stream| stream.sender.sight().cancel_cause.as_ref().map_or(Signal::Unheard, Signal::of),
  )
}
