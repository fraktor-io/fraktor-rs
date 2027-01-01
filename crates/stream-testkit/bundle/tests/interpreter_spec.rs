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

//! Port of `stream-tests/.../impl/fusing/InterpreterSpec.scala` (#1886).
//!
//! The operators under test are the production ones. Only the stages that the original defines itself
//! (`Doubler`, `KeepGoing` and `PushFinishStage`) are defined here.
//!
//! Six cases are open. `InterpreterSpec.scala:94`, `:119` and `:161` need the `Filter` that pulls in `preStart`
//! (`Ops.scala:105`), `:144`, `:161` and `:528` tell the cancellation by a completed stage apart
//! (`GraphStage.scala:926`), and `:501` needs the `IllegalArgumentException` of a pull on a closed port
//! (`GraphStage.scala:745`).

extern crate fraktor_actor;

use std::{
  any::Any,
  fmt::Debug,
  iter,
  marker::PhantomData,
  sync::{Arc, LazyLock, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::Flow,
  error::{NoMoreElementsNeededError, StreamError},
  graph_ops::{GraphDsl, GraphFlow},
  operators::{
    expand::ExpandStage, windowing::GroupedWeightedStage, AccumulateStage, BatchStage, FlowStage, TypedFlowStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InOutHandler, MaterializationEnv, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit, GraphSinkProbe, GraphSourceProbe, InterpreterTestEvent,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
/// Far more events than a case makes (`interpreter.execute(Int.MaxValue)`).
const LIMIT: usize = 10_000;

const UPSTREAM: &str = "upstream";
const DOWNSTREAM: &str = "downstream";

pub(super) fn request_one() -> InterpreterTestEvent {
  InterpreterTestEvent::RequestOne(UPSTREAM.into())
}

pub(super) fn on_next(element: impl Debug) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext(DOWNSTREAM.into(), format!("{element:?}"))
}

pub(super) fn on_complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(DOWNSTREAM.into())
}

pub(super) fn on_error(cause: &StreamError) -> InterpreterTestEvent {
  InterpreterTestEvent::OnError(DOWNSTREAM.into(), cause.clone())
}

pub(super) fn cancel(cause: &StreamError) -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel(UPSTREAM.into(), Some(cause.clone()))
}

/// `SubscriptionWithCancelException.NoMoreElementsNeeded`, which is one object.
static NO_MORE_ELEMENTS_NEEDED: LazyLock<StreamError> =
  LazyLock::new(|| StreamError::from_error(NoMoreElementsNeededError));

/// `Cancel(SubscriptionWithCancelException.NoMoreElementsNeeded)`.
fn cancel_no_more_elements_needed() -> InterpreterTestEvent {
  cancel(&NO_MORE_ELEMENTS_NEEDED)
}

/// `OneBoundedSetup`: operators between an upstream and a downstream probe on one interpreter
/// (`GraphInterpreterSpecKit.scala:585-688`).
pub(super) struct OneBounded {
  kit: GraphInterpreterSpecKit,
  upstream: usize,
  downstream: usize,
}

impl OneBounded {
  /// Runs `operators` with the default decider, which stops.
  pub(super) fn new<In, Out>(operators: Flow<In, Out, NotUsed>) -> Self
  where
    In: Send + 'static,
    Out: Debug + Send + 'static,
  {
    Self::uninitialized(operators).start()
  }

  /// `OneBoundedSetupWithDecider`.
  pub(super) fn with_decider<In, Out>(decider: SupervisionDecider, operators: Flow<In, Out, NotUsed>) -> Self
  where
    In: Send + 'static,
    Out: Debug + Send + 'static,
  {
    Self::new(operators.add_attributes(Attributes::supervision_strategy(decider)))
  }

  fn uninitialized<In, Out>(operators: Flow<In, Out, NotUsed>) -> Self
  where
    In: Send + 'static,
    Out: Debug + Send + 'static,
  {
    Self::wire(|builder, source, sink| {
      let (flow, _) = operators.graph().add_to(builder).expect("the operators are wired");
      builder.connect(source, flow.inlet()).expect("the upstream probe is wired");
      builder.connect(flow.outlet(), sink).expect("the downstream probe is wired");
    })
  }

  /// `OneBoundedSetup[Int]()`: the probes without an operator between them.
  fn only_boundaries() -> Self {
    Self::wire::<i32, i32>(|builder, source, sink| builder.connect(source, sink).expect("the probes are wired")).start()
  }

  fn wire<In: Send + 'static, Out: Debug + Send + 'static>(
    connect: impl FnOnce(&mut GraphDsl, Outlet<In>, Inlet<Out>),
  ) -> Self {
    let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut builder = GraphDsl::new();
    let source = builder.add(GraphSourceProbe::<In>::new(UPSTREAM, events.clone()));
    let sink = builder.add(GraphSinkProbe::<Out>::new(DOWNSTREAM, events.clone()));
    connect(&mut builder, source, sink);
    let graph = builder.build_closed().expect("a closed graph");
    let (interpreter, _) = graph.materialize(&MaterializationEnv::empty()).expect("the stages are created");
    Self {
      kit: GraphInterpreterSpecKit::from_uninitialized_interpreter(interpreter, events),
      upstream: source.stage(),
      downstream: sink.stage(),
    }
  }

  /// Starts the stages and lets the detached ones prefetch.
  fn start(mut self) -> Self {
    self.kit.init();
    self.kit.step_all();
    self
  }

  pub(super) fn on_next<T: Send + 'static>(&mut self, element: T) {
    self.kit.push_upstream(self.upstream, element, LIMIT);
  }

  pub(super) fn on_complete(&mut self) {
    self.kit.complete_upstream(self.upstream, LIMIT);
  }

  pub(super) fn on_next_and_complete<T: Send + 'static>(&mut self, element: T) {
    let pushed = self.kit.interpreter_mut().with_stage_context(self.upstream, |cx| {
      let pushed = cx.push(OUT, element);
      cx.complete(OUT);
      pushed
    });
    pushed.expect("the upstream probe runs").expect("the element was requested");
    self.kit.step_all();
  }

  pub(super) fn on_error(&mut self, error: StreamError) {
    self.kit.fail_upstream(self.upstream, error, LIMIT);
  }

  pub(super) fn request_one(&mut self) {
    self.kit.request_downstream(self.downstream, LIMIT);
  }

  pub(super) fn cancel(&mut self) {
    self.kit.cancel_downstream(self.downstream, Some(NO_MORE_ELEMENTS_NEEDED.clone()), LIMIT);
  }

  /// How many stages caught a failure of their `postStop`.
  pub(super) fn post_stop_failures(&self) -> usize {
    let interpreter = self.kit.interpreter();
    let stages = interpreter.to_snapshot().stage_labels.len();
    (0..stages).filter(|&stage| interpreter.stage(stage).post_stop_error_seen()).count()
  }

  /// `lastEvents() should be(Set(expected))`, which also rejects an event that came twice.
  #[track_caller]
  pub(super) fn expect_events(&mut self, expected: &[InterpreterTestEvent]) {
    let events = self.kit.last_events();
    let same = events.len() == expected.len() && expected.iter().all(|event| events.contains(event));
    assert!(same, "expected {expected:?} in any order, got {events:?}");
  }
}

/// A production operator whose element types are not declared by itself.
struct Typed<S, In, Out> {
  stage: S,
  elements: PhantomData<fn(In) -> Out>,
}

impl<S: FlowStage, In: 'static, Out: 'static> FlowStage for Typed<S, In, Out> {
  type Mat = S::Mat;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.stage.create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}

impl<S: FlowStage, In: 'static, Out: 'static> TypedFlowStage for Typed<S, In, Out> {
  type In = In;
  type Out = Out;
}

pub(crate) fn typed<In, Out>(stage: impl FlowStage<Mat = NotUsed>) -> Flow<In, Out, NotUsed>
where
  In: Send + 'static,
  Out: Send + 'static,
{
  Flow::from_graph(GraphFlow::from_flow_stage(Typed { stage, elements: PhantomData }))
}

/// `GroupedWeighted(size, ConstantFun.oneLong)`.
pub(super) fn grouped(size: i64) -> Flow<i32, Vec<i32>, NotUsed> {
  typed(GroupedWeightedStage::try_new(size, |_: &i32| 1).expect("a positive size"))
}

pub(super) fn expand(stage: ExpandStage<i32, i32>) -> Flow<i32, i32, NotUsed> {
  typed(stage)
}

pub(super) fn fold<T: Clone + Send + Sync + 'static>(
  zero: T,
  f: impl Fn(&mut T, T) + Send + Sync + 'static,
) -> Flow<T, T, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(AccumulateStage::fold(zero, f)))
}

fn sum() -> Flow<i32, i32, NotUsed> {
  fold(0, |total, x| *total += x)
}

/// `Batch(1L, ConstantFun.zeroLong, in => in, (agg, x) => agg + x)`.
fn conflate() -> Flow<i32, i32, NotUsed> {
  typed(BatchStage::weighted(1, |_: &i32| 0, |x: i32| x, |total, x| *total += x))
}

/// `Expand(Iterator.continually(_))`.
fn repeat() -> Flow<i32, i32, NotUsed> {
  expand(ExpandStage::new(iter::repeat))
}

/// `Expand(Iterator.from(_))`.
fn count_up() -> Flow<i32, i32, NotUsed> {
  expand(ExpandStage::new(|x| x..))
}

/// A stage that a spec defines itself (`SimpleLinearGraphStage`): `make` creates its handler.
struct LinearStage<F>(F);

impl<H: InOutHandler + 'static, F: Fn() -> H + Send + Sync + 'static> FlowStage for LinearStage<F> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler(Box::new((self.0)()));
    Ok((logic, NotUsed))
  }
}

pub(super) fn linear<T: Send + 'static, H: InOutHandler + 'static>(
  make: impl Fn() -> H + Send + Sync + 'static,
) -> Flow<T, T, NotUsed> {
  typed(LinearStage(make))
}

fn identity() -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|x| x)
}

/// `Take(1)`. `take` is an operator of `FlowWithContext` only, so the elements carry an empty context.
fn take_one() -> Flow<i32, i32, NotUsed> {
  let taken = FlowWithContext::as_source_with_context(|_: &i32| ()).take(1);
  taken.as_flow().via(Flow::from_function(|(x, ())| x))
}

/// Emits every element twice.
struct Doubler {
  latest: Option<i32>,
}

impl InOutHandler for Doubler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(IN)?;
    self.latest = Some(element);
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.latest.take() {
      | Some(element) => cx.push(OUT, element),
      | None => cx.pull(IN),
    }
    .map_err(StreamError::from_protocol)
  }
}

/// Repeats the last element once upstream has completed.
struct KeepGoing {
  last: i32,
}

impl InOutHandler for KeepGoing {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.last = cx.grab(IN)?;
    cx.push(OUT, self.last).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_closed_in(IN) { cx.push(OUT, self.last) } else { cx.pull(IN) }.map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// Pushes one element and completes, so a completion of upstream must never reach it.
struct PushFinishStage<F> {
  on_post_stop: F,
}

impl<F: Fn() + Send> InOutHandler for PushFinishStage<F> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: Box<dyn Any + Send> = cx.grab_any(IN).ok_or_else(|| StreamError::from_message("no element"))?;
    cx.push_any(OUT, element).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.fail_stage(StreamError::from_message("Cannot happen"));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), StreamError> {
    (self.on_post_stop)();
    Ok(())
  }
}

pub(super) fn push_finish<T: Send + 'static>(
  on_post_stop: impl Fn() + Clone + Send + Sync + 'static,
) -> Flow<T, T, NotUsed> {
  linear(move || PushFinishStage { on_post_stop: on_post_stop.clone() })
}

/// Interpreter must: implement map correctly (`InterpreterSpec.scala:39`).
#[test]
fn implement_map_correctly() {
  let mut s = OneBounded::new(Flow::from_function(|x: i32| x + 1));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[on_next(1)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[on_next(2)]);
  s.on_complete();
  s.expect_events(&[on_complete()]);
}

/// Interpreter must: implement chain of maps correctly (`InterpreterSpec.scala:58`).
#[test]
fn implement_chain_of_maps_correctly() {
  let mut s = OneBounded::new(
    Flow::from_function(|x: i32| x + 1).via(Flow::from_function(|x| x * 2)).via(Flow::from_function(|x| x + 1)),
  );
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[on_next(3)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[on_next(5)]);
  s.cancel();
  s.expect_events(&[cancel_no_more_elements_needed()]);
}

/// Interpreter must: work with only boundary ops (`InterpreterSpec.scala:81`).
#[test]
fn work_with_only_boundary_ops() {
  let mut s = OneBounded::only_boundaries();
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[on_next(0)]);
  s.on_complete();
  s.expect_events(&[on_complete()]);
}

/// Interpreter must: implement fold (`InterpreterSpec.scala:185`).
#[test]
fn implement_fold() {
  let mut s = OneBounded::new(sum());
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.on_complete();
  s.expect_events(&[on_next(3), on_complete()]);
}

/// Interpreter must: implement fold with proper cancel (`InterpreterSpec.scala:204`).
#[test]
fn implement_fold_with_proper_cancel() {
  let mut s = OneBounded::new(sum());
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.cancel();
  s.expect_events(&[cancel_no_more_elements_needed()]);
}

/// Interpreter must: work if fold completes while not in a push position (`InterpreterSpec.scala:224`).
#[test]
fn work_if_fold_completes_while_not_in_a_push_position() {
  let mut s = OneBounded::new(sum());
  s.expect_events(&[]);
  s.on_complete();
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[on_complete(), on_next(0)]);
}

/// Interpreter must: implement grouped (`InterpreterSpec.scala:236`).
#[test]
fn implement_grouped() {
  let mut s = OneBounded::new(grouped(3));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[on_next([0, 1, 2])]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(3);
  s.expect_events(&[request_one()]);
  s.on_complete();
  s.expect_events(&[on_next([3]), on_complete()]);
}

/// Interpreter must: implement batch (conflate) (`InterpreterSpec.scala:261`).
#[test]
fn implement_batch_conflate() {
  let mut s = OneBounded::new(conflate());
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[]);
  s.on_next(0);
  s.expect_events(&[on_next(0), request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[on_next(3)]);
  s.request_one();
  s.expect_events(&[]);
  s.on_next(4);
  s.expect_events(&[on_next(4), request_one()]);
  s.cancel();
  s.expect_events(&[cancel_no_more_elements_needed()]);
}

/// Interpreter must: implement expand (`InterpreterSpec.scala:291`).
#[test]
fn implement_expand() {
  let mut s = OneBounded::new(repeat());
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one(), on_next(0)]);
  s.request_one();
  s.expect_events(&[on_next(0)]);
  s.on_next(1);
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one(), on_next(1)]);
  s.request_one();
  s.expect_events(&[on_next(1)]);
  s.on_complete();
  s.expect_events(&[on_complete()]);
}

/// Interpreter must: work with batch-batch (conflate-conflate) (`InterpreterSpec.scala:317`).
#[test]
fn work_with_batch_batch_conflate_conflate() {
  let mut s = OneBounded::new(conflate().via(conflate()));
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[]);
  s.on_next(0);
  s.expect_events(&[on_next(0), request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[on_next(3)]);
  s.request_one();
  s.expect_events(&[]);
  s.on_next(4);
  s.expect_events(&[on_next(4), request_one()]);
  s.cancel();
  s.expect_events(&[cancel_no_more_elements_needed()]);
}

/// Interpreter must: work with expand-expand (`InterpreterSpec.scala:349`).
#[test]
fn work_with_expand_expand() {
  let mut s = OneBounded::new(count_up().via(count_up()));
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[on_next(0)]);
  s.request_one();
  s.expect_events(&[on_next(1)]);
  s.on_next(10);
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one(), on_next(2)]);
  s.request_one();
  s.expect_events(&[on_next(10)]);
  s.request_one();
  s.expect_events(&[on_next(11)]);
  s.on_complete();
  s.request_one();
  s.expect_events(&[on_complete(), on_next(12)]);
}

/// Interpreter must: implement batch-expand (conflate-expand) (`InterpreterSpec.scala:382`).
#[test]
fn implement_batch_expand_conflate_expand() {
  let mut s = OneBounded::new(conflate().via(repeat()));
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[on_next(0)]);
  s.request_one();
  s.expect_events(&[on_next(1)]);
  s.request_one();
  s.expect_events(&[on_next(1)]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[on_next(2)]);
  s.cancel();
  s.expect_events(&[cancel_no_more_elements_needed()]);
}

/// Interpreter must: implement doubler-conflate (doubler-batch) (`InterpreterSpec.scala:413`).
#[test]
fn implement_doubler_conflate_doubler_batch() {
  let mut s = OneBounded::new(linear(|| Doubler { latest: None }).via(conflate()));
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.request_one();
  s.expect_events(&[on_next(6)]);
}

/// Interpreter must: work with jumpback table and completed elements (`InterpreterSpec.scala:430`).
#[test]
fn work_with_jumpback_table_and_completed_elements() {
  let mut s =
    OneBounded::new(identity().via(identity()).via(linear(|| KeepGoing { last: 0 })).via(identity()).via(identity()));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[on_next(1)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[on_next(2)]);
  s.on_complete();
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[on_next(2)]);
  s.request_one();
  s.expect_events(&[on_next(2)]);
}

/// Interpreter must: work with pushAndFinish if upstream completes with pushAndFinish (`InterpreterSpec.scala:462`).
#[test]
fn work_with_push_and_finish_if_upstream_completes_with_push_and_finish() {
  let mut s = OneBounded::new(push_finish::<i32>(|| ()));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next_and_complete(0);
  s.expect_events(&[on_next(0), on_complete()]);
}

/// Interpreter must: work with pushAndFinish if indirect upstream completes with pushAndFinish (`InterpreterSpec.scala:474`).
#[test]
fn work_with_push_and_finish_if_indirect_upstream_completes_with_push_and_finish() {
  let mut s = OneBounded::new(identity().via(push_finish(|| ())).via(identity()));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next_and_complete(1);
  s.expect_events(&[on_next(1), on_complete()]);
}

/// Interpreter must: work with pushAndFinish if upstream completes with pushAndFinish and downstream immediately pulls (`InterpreterSpec.scala:488`).
#[test]
fn work_with_push_and_finish_if_upstream_completes_with_push_and_finish_and_downstream_immediately_pulls() {
  let mut s = OneBounded::new(push_finish(|| ()).via(sum()));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next_and_complete(1);
  s.expect_events(&[on_next(1), on_complete()]);
}

/// Interpreter must: implement take-take with pushAndFinish from upstream (`InterpreterSpec.scala:539`).
#[test]
fn implement_take_take_with_push_and_finish_from_upstream() {
  let mut s = OneBounded::new(take_one().via(take_one()));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next_and_complete(1);
  s.expect_events(&[on_next(1), on_complete()]);
}

#[test]
fn implement_filter_take_and_drop_correctly() {
  let pairs = FlowWithContext::as_source_with_context(|_: &i32| ()).filter(|x| *x != 0).drop(1).take(1);
  let mut s = OneBounded::new(pairs.as_flow().via(Flow::from_function(|(x, ())| x)));
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0);
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[on_next(2), on_complete(), InterpreterTestEvent::Cancel(UPSTREAM.into(), None)]);
}

#[test]
fn fuzzing_mode_with_deterministic_seed_delivers_all_elements() {
  let mut s = OneBounded::uninitialized(Flow::from_function(|x: i32| x + 1).via(Flow::from_function(|x| x * 3)));
  s.kit = s.kit.with_fuzzing_seed(0xCAFE_BABE);
  let mut s = s.start();
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(4);
  s.expect_events(&[on_next(15)]);
}
