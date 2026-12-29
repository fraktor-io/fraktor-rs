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

//! `Sink.eagerFutureSink` on stream actors (#3626): the five cases of `EagerFutureSinkSpec.scala` that a poll of
//! the future in `preStart` failed, the ends that the stage holds or meets, and the island and the attributes of
//! the created sink (`Sinks.scala:670-767`).

extern crate fraktor_actor;

#[expect(dead_code, reason = "the integration tests use the other ways to start the system")]
mod stream_system;

use std::{
  env,
  future::{pending, ready, Future},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
  },
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  async_map::StageFuture,
  attributes::{Attributes, NameAttribute},
  dsl::{Flow, Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::{GraphFragment, GraphStage},
  operators::{
    basic_sources_sinks::{HeadSink, SinkValue, TakeLastSink},
    lazy_future_unfold::EagerFutureSink,
    AccumulateStage, SinkStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::TestPromise;

use stream_system::StreamSystem;

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite()).map_or(1.0, |factor| factor.max(1.0)))
}

/// Polls `poll` until it gives a value.
fn await_some<T>(what: &str, poll: impl Fn() -> Option<T>) -> T {
  let deadline = Instant::now() + dilated(Duration::from_secs(10));
  loop {
    if let Some(value) = poll() {
      return value;
    }
    assert!(Instant::now() < deadline, "timed out waiting for {what}");
    sleep(dilated(Duration::from_millis(1)));
  }
}

fn await_value<T: Clone>(value: &SinkValue<T>) -> Result<T, StreamError> {
  await_some("the materialized value", || value.value())
}

/// `StreamSpec("initial-input-buffer-size = 1, max-input-buffer-size = 1")` (`EagerFutureSinkSpec.scala:27-30`).
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(1, 1).expect("a valid input buffer"))
}

fn run<T: Send + 'static, M: Send + 'static>(streams: &StreamSystem, source: Source<T>, sink: Sink<T, M>) -> M {
  source.to_mat(sink, Keep::right).run(streams).expect("the stream runs")
}

type CreateLogic<M> = dyn Fn(usize, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError> + Send + Sync;

/// A stage with one port.
struct OnePort<S, M> {
  inlets: usize,
  shape: fn(usize) -> S,
  initial_attributes: Attributes,
  create: Box<CreateLogic<M>>,
}

impl<S: 'static, M: Send + 'static> GraphStage for OnePort<S, M> {
  type Mat = M;
  type Shape = S;

  fn initial_attributes(&self) -> Attributes {
    self.initial_attributes.clone()
  }

  fn inlet_count(&self) -> usize {
    self.inlets
  }

  fn outlet_count(&self) -> usize {
    1 - self.inlets
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, M), StreamError> {
    let port = inlets.first().or(outlets.first()).expect("one port");
    (self.create)(*port, cx)
  }
}

fn source_with<T: Send + 'static>(
  create: impl Fn(usize, &CreateContext<'_>) -> Result<(StageLogic, NotUsed), StreamError> + Send + Sync + 'static,
) -> Source<T> {
  let shape = |stage| Outlet::new(stage, 0);
  let stage = OnePort { inlets: 0, shape, initial_attributes: Attributes::none(), create: Box::new(create) };
  Source::from_graph(GraphFragment::from_stage(stage))
}

fn sink_with<T: Send + 'static, M: Send + 'static>(
  create: impl Fn(usize, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError> + Send + Sync + 'static,
) -> Sink<T, M> {
  let shape = |stage| Inlet::new(stage, 0);
  let stage = OnePort { inlets: 1, shape, initial_attributes: Attributes::none(), create: Box::new(create) };
  Sink::from_graph(GraphFragment::from_stage(stage))
}

fn sink_of<T: Send + 'static, S: SinkStage>(stage: S) -> Sink<T, S::Mat> {
  let shape = |stage| Inlet::new(stage, 0);
  let initial_attributes = stage.initial_attributes();
  let create = Box::new(move |inlet, cx: &CreateContext<'_>| stage.create_logic_and_materialized_value(inlet, cx));
  Sink::from_graph(GraphFragment::from_stage(OnePort { inlets: 1, shape, initial_attributes, create }))
}

/// `Sink.eagerFutureSink(future)`.
fn eager<M: Send + 'static, F>(future: impl Fn() -> F + Send + Sync + 'static) -> Sink<i32, SinkValue<M>>
where
  F: Future<Output = Result<Sink<i32, M>, StreamError>> + Send + 'static,
{
  sink_of(EagerFutureSink::new(move || Box::pin(future()) as StageFuture<Sink<i32, M>>))
}

/// `Sink.eagerFutureSink(Future.successful(sink))`.
fn completed<M: Send + 'static>(sink: Sink<i32, M>) -> Sink<i32, SinkValue<M>> {
  eager(move || ready(Ok(sink.clone())))
}

/// `Sink.eagerFutureSink(promise.future)`, materialized once.
fn promised<M: Send + 'static>(promise: &TestPromise<Sink<i32, M>>) -> Sink<i32, SinkValue<M>> {
  let promise = promise.clone();
  eager(move || promise.future())
}

/// `Sink.seq`.
fn seq() -> Sink<i32, SinkValue<Vec<i32>>> {
  sink_of(TakeLastSink::new(usize::MAX))
}

fn head() -> Sink<i32, SinkValue<i32>> {
  sink_of(HeadSink::new())
}

fn range(to: i32) -> Source<i32> {
  Source::from_vec((1..=to).collect())
}

/// What the created sink gives in the end (`.run().flatten`).
fn flattened<T: Clone>(value: &SinkValue<SinkValue<T>>) -> Result<T, StreamError> {
  await_value(&await_value(value)?)
}

fn boom() -> StreamError {
  StreamError::from_message("boom")
}

/// `EagerFutureSinkSpec.scala:36-43`.
#[test]
fn works_with_an_already_completed_future() {
  let streams = stream_system();
  for _ in 0..50 {
    let value = run(&streams, range(3), completed(seq()));
    assert_eq!(flattened(&value).expect("the elements"), [1, 2, 3]);
  }
}

/// `EagerFutureSinkSpec.scala:45-54`. The promise races with the start of the stage.
#[test]
fn works_when_the_future_completes_after_elements_arrive() {
  let streams = stream_system();
  for _ in 0..50 {
    let promise = TestPromise::new();
    let value = run(&streams, range(3), promised(&promise));
    promise.success(seq());
    assert_eq!(flattened(&value).expect("the elements"), [1, 2, 3]);
  }
}

/// Elements and then a failure, in the event of the first demand.
fn one_then_fails(error: StreamError) -> Source<i32> {
  struct Emits(StreamError);
  impl OutHandler for Emits {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.push(OutletId::new(0), 1).map_err(StreamError::from_protocol)?;
      cx.fail(OutletId::new(0), self.0.clone());
      Ok(())
    }
  }
  source_with(move |outlet, _| {
    let mut logic = StageLogic::new(vec![], vec![outlet]);
    logic.set_out_handler(0, Box::new(Emits(error.clone())));
    Ok((logic, NotUsed))
  })
}

/// `EagerFutureSinkSpec.scala:109-119`, and the same with a completed future.
#[test]
fn propagates_an_upstream_failure_behind_a_held_element() {
  let streams = stream_system();
  let error = boom();
  let promise = TestPromise::new();
  let late = run(&streams, one_then_fails(error.clone()), promised(&promise));
  promise.success(seq());
  let early = run(&streams, one_then_fails(error.clone()), completed(seq()));
  for value in [late, early] {
    let failure = flattened(&value).expect_err("the failure of the upstream");
    assert!(failure.same_instance(&error), "{failure}");
  }
}

/// `EagerFutureSinkSpec.scala:121-128`.
#[test]
fn works_with_a_fold_on_a_non_empty_stream() {
  let streams = stream_system();
  let fold = Flow::from_function(|element: i32| element)
    .via_stage(AccumulateStage::fold(0, |sum: &mut i32, element: i32| *sum += element))
    .to_mat(head(), Keep::right);
  assert_eq!(flattened(&run(&streams, range(3), completed(fold))).expect("the sum"), 6);
}

/// `EagerFutureSinkSpec.scala:162-169`.
#[test]
fn cancels_the_upstream_when_the_created_sink_cancels() {
  let streams = stream_system();
  assert_eq!(flattened(&run(&streams, range(5), completed(head()))).expect("the first element"), 1);
}

/// `EagerFutureSinkSpec.scala:56-76`.
#[test]
fn an_empty_upstream_completes_the_created_sink() {
  let streams = stream_system();
  let promise = TestPromise::new();
  let late = run(&streams, range(0), promised(&promise));
  promise.success(seq());
  for value in [run(&streams, range(0), completed(seq())), late] {
    assert_eq!(flattened(&value).expect("no element"), Vec::<i32>::new());
  }
}

/// `Sinks.scala:674-677`: the failure of the future wins also over a failure of the upstream that came first.
#[test]
fn a_failed_future_fails_the_value() {
  let streams = stream_system();
  let error = boom();
  for source in [range(3), range(0), Source::failed(StreamError::from_message("the upstream failed"))] {
    let (raised, promise) = (error.clone(), TestPromise::<Sink<i32, NotUsed>>::new());
    let early = run(&streams, source.clone(), eager::<NotUsed, _>(move || ready(Err(raised.clone()))));
    let late = run(&streams, source, promised(&promise));
    promise.failure(error.clone());
    for value in [early, late] {
      let failure = await_value(&value).map(drop).expect_err("the failure of the future");
      assert!(failure.same_instance(&error), "{failure}");
    }
  }
}

/// `Sinks.scala:758-762`, and a future that panics, which is a failed one in Scala.
#[test]
fn a_panic_of_the_future_or_of_the_materialization_fails_the_value() {
  let streams = stream_system();
  let future = run(&streams, range(3), eager::<NotUsed, _>(|| async { panic!("no sink") }));
  let materialization = run(&streams, range(3), completed(sink_with::<i32, NotUsed>(|_, _| panic!("no logic"))));
  for (value, message) in [(future, "no sink"), (materialization, "no logic")] {
    let failure = await_value(&value).map(drop).expect_err("the panic");
    assert!(failure.to_string().contains(message), "{failure}");
  }
}

/// Tells when it is dropped.
struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
  fn drop(&mut self) {
    self.0.store(true, Ordering::SeqCst);
  }
}

/// `EagerFutureSinkSpec.scala:181-191`. The stage lets go of the future as well.
#[test]
fn an_abrupt_termination_fails_the_value_and_drops_the_future() {
  let streams = stream_system();
  let dropped = Arc::new(AtomicBool::new(false));
  let seen = dropped.clone();
  let sink = eager::<NotUsed, _>(move || {
    let guard = Dropped(seen.clone());
    async move {
      let _guard = guard;
      pending().await
    }
  });
  let (_maybe, value) = Source::maybe().to_mat(sink, Keep::both).run(&streams).expect("the stream runs");
  streams.shutdown();
  let failure = await_value(&value).map(drop).expect_err("an abrupt termination");
  assert!(failure.downcast_ref::<AbruptStageTerminationError>().is_some(), "{failure}");
  await_some("the drop of the future", || dropped.load(Ordering::SeqCst).then_some(()));
}

/// Tells when it is dropped, and panics.
struct PanicsOnDrop(Arc<AtomicBool>);

impl Drop for PanicsOnDrop {
  fn drop(&mut self) {
    self.0.store(true, Ordering::SeqCst);
    panic!("a drop that panics");
  }
}

fn assert_abrupt_termination(value: &SinkValue<NotUsed>) {
  let failure = await_value(value).expect_err("an abrupt termination");
  assert!(failure.downcast_ref::<AbruptStageTerminationError>().is_some(), "{failure}");
}

/// `Sinks.scala:765-767`. A future is user code in Rust, so that its drop can panic.
#[test]
fn an_abrupt_termination_fails_the_value_when_the_drop_of_the_future_panics() {
  let streams = stream_system();
  let dropped = Arc::new(AtomicBool::new(false));
  let seen = dropped.clone();
  let sink = eager::<NotUsed, _>(move || {
    let guard = PanicsOnDrop(seen.clone());
    async move {
      let _guard = guard;
      pending().await
    }
  });
  let (_maybe, value) = Source::maybe().to_mat(sink, Keep::both).run(&streams).expect("the stream runs");
  streams.shutdown();
  await_some("the drop of the future", || dropped.load(Ordering::SeqCst).then_some(()));
  assert_abrupt_termination(&value);
}

/// Gives one element whose drop panics, and tells that it has.
struct GivesPanicsOnDrop {
  given: Arc<AtomicBool>,
  dropped: Arc<AtomicBool>,
}

impl OutHandler for GivesPanicsOnDrop {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), PanicsOnDrop(self.dropped.clone())).map_err(StreamError::from_protocol)?;
    self.given.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// The same with the drops of the future and of the held element. Neither skips the other.
#[test]
fn an_abrupt_termination_drops_the_held_element_when_the_drops_panic() {
  let streams = stream_system();
  let [given, element, future] = [(); 3].map(|()| Arc::new(AtomicBool::new(false)));
  let (gives, in_element, in_future) = (given.clone(), element.clone(), future.clone());
  let source = source_with::<PanicsOnDrop>(move |outlet, _| {
    let mut logic = StageLogic::new(vec![], vec![outlet]);
    logic.set_out_handler(0, Box::new(GivesPanicsOnDrop { given: gives.clone(), dropped: in_element.clone() }));
    Ok((logic, NotUsed))
  });
  let sink = sink_of(EagerFutureSink::<PanicsOnDrop, NotUsed>::new(move || {
    let guard = PanicsOnDrop(in_future.clone());
    Box::pin(async move {
      let _guard = guard;
      pending().await
    })
  }));
  let value = run(&streams, source, sink);
  await_some("the element", || given.load(Ordering::SeqCst).then_some(()));
  streams.shutdown();
  await_some("the drop of the future", || future.load(Ordering::SeqCst).then_some(()));
  await_some("the drop of the element", || element.load(Ordering::SeqCst).then_some(()));
  assert_abrupt_termination(&value);
}

/// Records the actor that runs it, and leaves at once.
fn runner(running: &Arc<OnceLock<ActorRef>>, names: &Arc<OnceLock<Vec<String>>>) -> Sink<i32, NotUsed> {
  struct Leaves;
  impl InHandler for Leaves {
    fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let (running, names) = (running.clone(), names.clone());
  sink_with(move |inlet, cx| {
    let inherited = cx.inherited().filtered::<NameAttribute>().iter().map(|name| name.name().to_owned()).collect();
    names.set(inherited).expect("one materialization");
    let (mut logic, running) = (StageLogic::new(vec![inlet], vec![]), running.clone());
    logic.set_in_handler(0, Box::new(Leaves));
    logic.set_pre_start(move |cx| {
      let actor = cx.sub_fusing_materializer().and_then(|host| host.host_actor()).expect("an actor runs the stage");
      running.set(actor).expect("one start");
      cx.cancel(InletId::new(0), None);
      Ok(())
    });
    Ok((logic, NotUsed))
  })
}

/// `Sinks.scala:705-706`: the created sink runs in the actor of the stage, beneath its attributes.
#[test]
fn the_created_sink_runs_in_the_island_and_beneath_the_attributes_of_the_stage() {
  let streams = stream_system();
  let (outer, inner, names) = (Arc::new(OnceLock::new()), Arc::new(OnceLock::new()), Arc::new(OnceLock::new()));
  let created = runner(&inner, &names);
  let host = outer.clone();
  let upstream = source_with(move |outlet, _| {
    let (mut logic, host) = (StageLogic::new(vec![], vec![outlet]), host.clone());
    logic.set_out_handler(0, Box::new(Quiet));
    logic.set_pre_start(move |cx| {
      let actor = cx.sub_fusing_materializer().and_then(|host| host.host_actor()).expect("an actor runs the stage");
      host.set(actor).expect("one start");
      Ok(())
    });
    Ok((logic, NotUsed))
  });
  let value = run(&streams, upstream, completed(created).add_attributes(Attributes::name("mine")));
  await_value(&value).expect("the created sink");
  let inner = await_some("the start of the created sink", || inner.get().cloned());
  assert!(outer.get() == Some(&inner), "one actor runs both");
  assert!(names.get().expect("the names").iter().any(|name| name == "mine"), "{names:?}");
}

/// Gives nothing.
struct Quiet;

impl OutHandler for Quiet {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The stage takes the inherited cancellation strategy, so the upstream sees the leaving sink only after the delay.
#[test]
fn an_inherited_delay_defers_the_cancellation_of_the_upstream() {
  struct Leaving(Arc<OnceLock<Instant>>);
  impl OutHandler for Leaving {
    fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
      self.0.set(Instant::now()).expect("one cancellation");
      cx.complete_stage();
      Ok(())
    }
  }
  let streams = stream_system();
  let (cancelled, seen) = (Arc::new(OnceLock::new()), Arc::new(OnceLock::new()));
  let probe = cancelled.clone();
  let upstream = source_with(move |outlet, _| {
    let mut logic = StageLogic::new(vec![], vec![outlet]);
    logic.set_out_handler(0, Box::new(Leaving(probe.clone())));
    Ok((logic, NotUsed))
  });
  let delay = dilated(Duration::from_millis(200));
  let strategy = CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage);
  let sink = completed(runner(&seen, &Arc::new(OnceLock::new())));
  let started = Instant::now();
  drop(run(&streams, upstream, sink.add_attributes(Attributes::cancellation_strategy(strategy))));
  let cancelled = await_some("the cancellation", || cancelled.get().copied());
  assert!(cancelled - started >= delay, "the upstream saw the cancellation after {:?}", cancelled - started);
}
