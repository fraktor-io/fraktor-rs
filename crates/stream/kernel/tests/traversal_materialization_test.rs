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

//! What a materialized `Traversal` runs, and what a failed one leaves behind.

mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  operators::{OverflowStrategy, SourceStage},
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::{StageActorReceive, StreamSupervisor},
  traversal::{MatValue, TraversalBuilder},
};
use support::{TestSystem, TestTime};

type Received = Arc<Mutex<Vec<(&'static str, i32)>>>;

struct Single(i32);

impl OutHandler for Single {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), self.0).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }
}

struct Collect(&'static str, Received);

impl InHandler for Collect {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(InletId::new(0))?;
    self.1.lock().unwrap().push((self.0, element));
    Ok(())
  }
}

/// A source of `element` and a sink named `name` that are wired to each other, the sink first.
fn pair(name: &'static str, element: i32, received: &Received) -> TraversalBuilder {
  let received = received.clone();
  let mut builder = TraversalBuilder::new(1);
  builder.push_atomic(1, 1, 0, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Collect(name, received.clone())));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, MatValue::not_used()))
  });
  builder.push_atomic(2, 0, 1, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Single(element)));
    Ok((logic, MatValue::not_used()))
  });
  builder.wire_out(0, 0).unwrap();
  builder.add_keep_none();
  builder
}

#[test]
fn an_imported_traversal_keeps_its_own_wires() {
  let (mut system, supervisor) = TestSystem::start("ImportedTraversal");
  let received = Received::default();
  let mut graph = pair("first", 1, &received);
  graph.import_steps(pair("second", 2, &received));
  graph.add_keep_none();
  graph.complete().unwrap();

  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  materializer.materialize_traversal(&graph.build_traversal().unwrap()).unwrap();
  system.run_until_idle();

  let mut received = received.lock().unwrap().clone();
  received.sort_unstable();
  assert_eq!(received, [("first", 1), ("second", 2)]);
}

#[test]
fn a_factory_that_fails_or_panics_leaves_no_timer_of_the_stages_before_it() {
  type Last = fn(&CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError>;
  let endings: [(&str, Last); 2] =
    [("fails", |_| Err(StreamError::from_message("the factory fails"))), ("panics", |_| panic!("the factory panics"))];
  for (how, last) in endings {
    let (_system, supervisor) = TestSystem::start("FailingFactory");
    let clock = SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO)));
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor).with_clock(clock);
    let timers: Arc<Mutex<Option<StageTimerRegistry>>> = Arc::default();
    let slot = timers.clone();
    let mut builder = TraversalBuilder::linear();
    builder.push_atomic(1, 0, 0, move |ins, outs, cx| {
      let registry = cx.env().timers().expect("the timers of the island").clone();
      registry.stage_timers(0).schedule_once(TimerKey::STAGE, Duration::from_secs(1)).expect("the timer is scheduled");
      assert_eq!(registry.queued(), 1);
      *slot.lock().unwrap() = Some(registry);
      Ok((StageLogic::new(ins, outs), MatValue::not_used()))
    });
    builder.push_atomic(2, 0, 0, move |_, _, cx| last(cx));
    builder.add_keep_none();
    builder.complete().unwrap();
    let traversal = builder.build_traversal().unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| materializer.materialize_traversal(&traversal).map(drop)));

    assert!(!matches!(result, Ok(Ok(()))), "a factory that {how} fails the materialization");
    let timers = timers.lock().unwrap();
    assert_eq!(timers.as_ref().expect("the first stage was created").queued(), 0, "a factory that {how}");
  }
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn failed_or_panicking_visit_aborts_created_stages_and_releases_actor_resources() {
  type Ending = fn(&mut TraversalBuilder);
  let cases: [(&str, Ending, &str); 3] = [
    (
      "later factory error",
      |builder| {
        builder.push_atomic(3, 0, 0, |_, _, _| Err(StreamError::from_message("later factory boom")));
        builder.add_keep_none();
      },
      "later factory boom",
    ),
    (
      "later factory panic",
      |builder| {
        builder.push_atomic(3, 0, 0, |_, _, _| panic!("later factory panic"));
        builder.add_keep_none();
      },
      "materialization aborted during unwind",
    ),
    (
      "materialized value transform error",
      |builder| {
        builder.transform_mat(|_| Err(StreamError::from_message("transform boom")));
      },
      "transform boom",
    ),
  ];

  for (label, add_failure, expected_reason) in cases {
    let (mut system, supervisor) = TestSystem::start("VisitCleanup");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let source_ref: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let stage_actor_ref: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let owned_child_ref: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let aborted_reasons: Arc<Mutex<Vec<String>>> = Arc::default();
    let post_stop_ran = Arc::new(AtomicBool::new(false));

    let source_slot = source_ref.clone();
    let child_slot = owned_child_ref.clone();
    let abort_one = aborted_reasons.clone();
    let post_stop_flag = post_stop_ran.clone();
    let mut builder = TraversalBuilder::linear();
    builder.push_atomic(1, 0, 1, move |_, outs, cx| {
      let source =
        ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 4, OverflowStrategy::DropTail);
      let (mut logic, actor_ref) = source.create_logic_and_materialized_value(outs[0], cx)?;
      let child = cx.env().supervisor().expect("supervisor").actor_of(Props::new(|| IdleActor), "owned-child").unwrap();
      logic.own_actor(child.clone());
      let reasons = abort_one.clone();
      logic.set_boundary_abort(move |err| {
        reasons.lock().unwrap().push(err.to_string());
        Ok(())
      });
      let flag = post_stop_flag.clone();
      logic.set_post_stop(move || flag.store(true, Ordering::SeqCst));
      *source_slot.lock().unwrap() = Some(actor_ref);
      *child_slot.lock().unwrap() = Some(child);
      Ok((logic, MatValue::not_used()))
    });

    let eager_slot = stage_actor_ref.clone();
    let abort_two = aborted_reasons.clone();
    builder.push_atomic(2, 1, 0, move |ins, outs, cx| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_in_handler(0, Box::new(Collect("never", Arc::default())));
      let sup = cx.env().supervisor().expect("supervisor");
      let eager = logic.eager_stage_actor(sup, StageActorReceive::new(|_, _, _| Ok(())))?;
      let reasons = abort_two.clone();
      logic.set_boundary_abort(move |err| {
        reasons.lock().unwrap().push(err.to_string());
        Ok(())
      });
      *eager_slot.lock().unwrap() = Some(eager);
      Ok((logic, MatValue::not_used()))
    });
    builder.add_keep_none();
    add_failure(&mut builder);
    builder.complete().unwrap();
    let traversal = builder.build_traversal().unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| materializer.materialize_traversal(&traversal).map(drop)));
    system.run_until_idle();

    assert!(!matches!(result, Ok(Ok(()))), "{label}: materialization must fail");
    assert!(
      source_ref.lock().unwrap().as_ref().expect("source ref").is_terminated(),
      "{label}: ActorRefSource registration must be removed"
    );
    assert!(
      stage_actor_ref.lock().unwrap().as_ref().expect("eager stage actor").is_terminated(),
      "{label}: eager stage actor must be stopped"
    );
    assert!(
      owned_child_ref.lock().unwrap().as_ref().expect("owned child actor").is_terminated(),
      "{label}: owned child actor must be stopped"
    );
    assert_eq!(
      *aborted_reasons.lock().unwrap(),
      vec![expected_reason.to_owned(), expected_reason.to_owned()],
      "{label}: every created stage's boundary_abort hook must run"
    );
    assert!(!post_stop_ran.load(Ordering::SeqCst), "{label}: unstarted stage must not invoke post_stop");
  }
}

#[test]
fn connection_mismatch_aborts_both_earlier_stages_and_the_mismatched_stage() {
  let (mut system, supervisor) = TestSystem::start("ConnectionMismatchCleanup");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let child_one: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let child_two: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let aborted_count = Arc::new(Mutex::new(Vec::new()));

  let slot_one = child_one.clone();
  let abort_one = aborted_count.clone();
  let mut builder = TraversalBuilder::linear();
  builder.push_atomic(1, 0, 1, move |ins, outs, cx| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Single(0)));
    let child = cx.env().supervisor().expect("supervisor").actor_of(Props::new(|| IdleActor), "child-one").unwrap();
    logic.own_actor(child.clone());
    let reasons = abort_one.clone();
    logic.set_boundary_abort(move |err| {
      reasons.lock().unwrap().push(err.to_string());
      Ok(())
    });
    *slot_one.lock().unwrap() = Some(child);
    Ok((logic, MatValue::not_used()))
  });

  let slot_two = child_two.clone();
  let abort_two = aborted_count.clone();
  builder.push_atomic(2, 1, 0, move |_, outs, cx| {
    // Deliberately drop the inlet connection to trigger the connection-mismatch check.
    let mut logic = StageLogic::new(Vec::new(), outs);
    let child = cx.env().supervisor().expect("supervisor").actor_of(Props::new(|| IdleActor), "child-two").unwrap();
    logic.own_actor(child.clone());
    let reasons = abort_two.clone();
    logic.set_boundary_abort(move |err| {
      reasons.lock().unwrap().push(err.to_string());
      Ok(())
    });
    *slot_two.lock().unwrap() = Some(child);
    Ok((logic, MatValue::not_used()))
  });
  builder.set_attributes(Attributes::async_boundary());
  builder.add_keep_none();
  builder.complete().unwrap();

  let err = materializer.materialize_traversal(&builder.build_traversal().unwrap()).expect_err("must reject mismatch");
  system.run_until_idle();

  assert!(err.to_string().contains("must keep its connections"), "unexpected error: {err}");
  assert!(child_one.lock().unwrap().as_ref().expect("child one").is_terminated(), "earlier stage's child must stop");
  assert!(
    child_two.lock().unwrap().as_ref().expect("child two").is_terminated(),
    "mismatched stage's child must also stop"
  );
  assert_eq!(aborted_count.lock().unwrap().len(), 2, "both stages must receive boundary_abort");
}

#[derive(Clone, Default)]
struct CountingExecutor(Arc<AtomicUsize>);

impl DispatcherExecutor for CountingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.fetch_add(1, Ordering::SeqCst);
    task.run();
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for CountingExecutor {
  fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

struct SingleStage(i32);

impl GraphStage for SingleStage {
  type Mat = ();
  type Shape = Outlet<i32>;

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
    ins: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Single(self.0)));
    Ok((logic, ()))
  }
}

struct CollectStage(&'static str, Received);

impl GraphStage for CollectStage {
  type Mat = ();
  type Shape = Inlet<i32>;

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
    ins: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Collect(self.0, self.1.clone())));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, ()))
  }
}

fn wait_until(system: &mut ActorSystem, mut cond: impl FnMut() -> bool, what: &str) {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while !cond() {
    system.run_until_idle();
    if cond() {
      return;
    }
    assert!(Instant::now() < deadline, "timed out waiting for: {what}");
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
}

#[test]
fn empty_default_island_starts_actor_on_default_dispatcher_and_terminates_cleanly() {
  const DEFAULT_ISLAND_DISP: &str = "empty-default-island-disp";
  let boundary = Arc::new(ChannelBoundary::new());
  let default_island_runs = Arc::new(AtomicUsize::new(0));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(DEFAULT_ISLAND_DISP, Arc::new(CountingExecutor(default_island_runs.clone())), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("EmptyDefaultIslandStarts", boundary, setup);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let materializer = StreamMaterializer::defaults()
    .with_supervisor(&supervisor)
    .with_attributes(Attributes::dispatcher(DEFAULT_ISLAND_DISP));

  // GraphDsl path: every stage is in an explicit island on DEFAULT_DISPATCHER_ID, leaving the default island empty.
  let received = Received::default();
  let mut dsl = GraphDsl::new();
  let (src_out, src_mat) = GraphFragment::from_stage(SingleStage(42))
    .add_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID))
    .add_to(&mut dsl)
    .unwrap();
  let (sink_in, sink_mat) = GraphFragment::from_stage(CollectStage("dsl", received.clone()))
    .add_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID))
    .add_to(&mut dsl)
    .unwrap();
  dsl.discard(src_mat).unwrap();
  dsl.connect(src_out, sink_in).unwrap();
  let closed = dsl.build(sink_mat).unwrap();

  materializer.materialize_graph(&closed).expect("graph with empty default island materializes");
  wait_until(
    &mut system,
    || *received.lock().unwrap() == vec![("dsl", 42)] && materializer.retained_count() == 0,
    "dsl graph completes and releases all island actors including empty default island",
  );

  assert!(
    default_island_runs.load(Ordering::SeqCst) > 0,
    "empty default island must start an actor on its resolved dispatcher"
  );

  // Traversal path: every stage is in an explicit island on DEFAULT_DISPATCHER_ID, leaving the default island empty.
  let before_traversal = default_island_runs.load(Ordering::SeqCst);
  let mut src_builder = TraversalBuilder::linear();
  src_builder.push_atomic(1, 0, 1, |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Single(99)));
    Ok((logic, MatValue::not_used()))
  });
  src_builder.set_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID));

  let received_for_sink = received.clone();
  let mut sink_builder = TraversalBuilder::linear();
  sink_builder.push_atomic(2, 1, 0, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Collect("traversal", received_for_sink.clone())));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, MatValue::not_used()))
  });
  sink_builder.set_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID));

  let mut graph = TraversalBuilder::linear();
  graph.import_steps(src_builder);
  graph.import_steps(sink_builder);
  graph.add_keep_none();
  graph.complete().unwrap();

  materializer
    .materialize_traversal(&graph.build_traversal().unwrap())
    .expect("traversal with empty default island materializes");
  wait_until(
    &mut system,
    || *received.lock().unwrap() == vec![("dsl", 42), ("traversal", 99)] && materializer.retained_count() == 0,
    "traversal completes and releases all island actors including empty default island",
  );

  assert!(
    default_island_runs.load(Ordering::SeqCst) > before_traversal,
    "traversal with empty default island must also start an actor on its resolved dispatcher"
  );
}

#[test]
fn empty_default_island_with_unconfigured_dispatcher_fails_and_aborts_nested_islands() {
  const MISSING_DISP: &str = "unconfigured-empty-default-disp";
  let (mut system, supervisor) = TestSystem::start("EmptyDefaultIslandMissingDisp");
  let clock = SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO)));
  let base_mat = StreamMaterializer::defaults().with_supervisor(&supervisor).with_clock(clock);

  // Reference error from a non-empty default island using the same unconfigured dispatcher.
  let mut baseline = TraversalBuilder::linear();
  baseline.push_atomic(1, 0, 0, |ins, outs, _| Ok((StageLogic::new(ins, outs), MatValue::not_used())));
  baseline.complete().unwrap();
  let expected_err = base_mat
    .with_attributes(Attributes::dispatcher(MISSING_DISP))
    .materialize_traversal(&baseline.build_traversal().unwrap())
    .expect_err("unconfigured dispatcher on non-empty default island must fail");
  system.run_until_idle();

  // Case 1: unconfigured dispatcher on materializer defaults; every stage runs on DEFAULT_DISPATCHER_ID.
  let owned_child: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let stage_timers: Arc<Mutex<Option<StageTimerRegistry>>> = Arc::default();
  let aborted = Arc::new(AtomicBool::new(false));
  let child_slot = owned_child.clone();
  let timers_slot = stage_timers.clone();
  let aborted_flag = aborted.clone();

  let mut src_builder = TraversalBuilder::linear();
  src_builder.push_atomic(1, 0, 1, move |ins, outs, cx| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Single(0)));
    let child = cx.env().supervisor().expect("supervisor").actor_of(Props::new(|| IdleActor), "nested-owned").unwrap();
    logic.own_actor(child.clone());
    let registry = cx.env().timers().expect("timers").clone();
    registry.stage_timers(0).schedule_once(TimerKey::STAGE, Duration::from_secs(1)).expect("the timer is scheduled");
    let flag = aborted_flag.clone();
    logic.set_boundary_abort(move |_| {
      flag.store(true, Ordering::SeqCst);
      Ok(())
    });
    *child_slot.lock().unwrap() = Some(child);
    *timers_slot.lock().unwrap() = Some(registry);
    logic.set_out_handler(0, Box::new(Single(7)));
    Ok((logic, MatValue::not_used()))
  });
  src_builder.set_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID));

  let received = Received::default();
  let received_for_sink = received.clone();
  let mut sink_builder = TraversalBuilder::linear();
  sink_builder.push_atomic(2, 1, 0, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Collect("never", received_for_sink.clone())));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, MatValue::not_used()))
  });
  sink_builder.set_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID));

  let mut graph = TraversalBuilder::linear();
  graph.import_steps(src_builder);
  graph.import_steps(sink_builder);
  graph.add_keep_none();
  graph.complete().unwrap();

  let empty_default_err = base_mat
    .with_attributes(Attributes::dispatcher(MISSING_DISP))
    .materialize_traversal(&graph.build_traversal().unwrap())
    .expect_err("unconfigured dispatcher on empty default island must fail");
  system.run_until_idle();

  assert_eq!(
    empty_default_err.to_string(),
    expected_err.to_string().replace("/flow-0-0-", "/flow-1-0-"),
    "empty default island must fail with the same dispatcher-lookup error as a non-empty default island"
  );
  assert!(
    owned_child.lock().unwrap().as_ref().expect("owned child").is_terminated(),
    "nested island owned child actor must be stopped when empty default island fails"
  );
  assert_eq!(
    stage_timers.lock().unwrap().as_ref().expect("timers").queued(),
    0,
    "nested island timers must be cleared when empty default island fails"
  );
  assert!(aborted.load(Ordering::SeqCst), "nested island boundary abort hook must run on rollback");
  assert!(received.lock().unwrap().is_empty(), "nested stages must not run after default island failure");
  assert_eq!(base_mat.retained_count(), 0, "no island actor may remain retained after failure");

  // Case 2: unconfigured dispatcher on ClosedGraph outer attributes; every stage runs on DEFAULT_DISPATCHER_ID.
  let mut dsl = GraphDsl::new();
  let (src_out, src_mat) = GraphFragment::from_stage(SingleStage(11))
    .add_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID))
    .add_to(&mut dsl)
    .unwrap();
  let (sink_in, sink_mat) = GraphFragment::from_stage(CollectStage("never-dsl", received.clone()))
    .add_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID))
    .add_to(&mut dsl)
    .unwrap();
  dsl.discard(src_mat).unwrap();
  dsl.connect(src_out, sink_in).unwrap();
  let closed = dsl.build(sink_mat).unwrap().add_attributes(Attributes::dispatcher(MISSING_DISP));

  let dsl_err = base_mat
    .materialize_graph(&closed)
    .expect_err("ClosedGraph with unconfigured dispatcher on empty default island must fail");
  system.run_until_idle();

  assert_eq!(dsl_err.to_string(), expected_err.to_string().replace("/flow-0-0-", "/flow-2-0-"));
  assert!(received.lock().unwrap().is_empty());
  assert_eq!(base_mat.retained_count(), 0);
}

/// The actor of the empty default island stops in its `preStart`
/// (`ActorGraphInterpreter.scala:953-967,1003-1010`), so only the island that has stages is retained.
#[test]
fn empty_default_island_is_not_retained_as_a_running_island() {
  let (mut system, supervisor) = TestSystem::start("EmptyDefaultIslandRetention");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);

  let mut graph = TraversalBuilder::linear();
  graph.push_atomic(1, 0, 0, |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    Ok((logic, MatValue::not_used()))
  });
  graph.set_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID));
  graph.complete().unwrap();
  materializer.materialize_traversal(&graph.build_traversal().unwrap()).expect("the graph runs");

  assert_eq!(materializer.retained_count(), 1, "no island actor has started yet");
  system.run_until_idle();
  assert_eq!(materializer.retained_count(), 1, "the island with a stage runs");

  materializer.shutdown();
  system.run_until_idle();
  assert_eq!(materializer.retained_count(), 0);
}
