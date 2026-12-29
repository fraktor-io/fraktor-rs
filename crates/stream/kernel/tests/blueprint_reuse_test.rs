// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Reusable blueprint, isolation, validation, and Arc-lifetime tests (#107).

extern crate fraktor_actor;

#[allow(dead_code, reason = "shared test system helpers for actor interop tests")]
mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use core::iter::{repeat, Empty};
use std::{
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_domain::{
  graph_ops::GraphWiringError,
  termination_signal::{SignalKind, TerminationState},
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  async_map::{map_async::MapAsyncStage, map_async_unordered::MapAsyncUnorderedStage},
  attributes::Attributes,
  boundary::{Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch, UniqueKillSwitch},
  graph_ops::{junction::Broadcast, GraphDsl, GraphFragment, GraphStage, PartialGraph, StageRef, TypedFlow},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{expand::ExpandStage, recover::RecoverSource, FlowStage, MapStage, OverflowStrategy, SourceStage},
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId, UniformFanInShape, UniformFanOutShape},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};
use support::{TestSystem, TestTime};

const LIMIT: usize = 10_000;

/// Requests everything and keeps what arrives.
#[derive(Default)]
struct Collected {
  items: Mutex<Vec<i32>>,
  completed: AtomicBool,
}

impl Subscriber<i32> for Collected {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(i64::MAX)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.items.lock().unwrap().push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    panic!("the stream failed: {error}");
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.completed.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// A sink that materializes to a new collector each time.
fn collected() -> Sink<i32, Arc<Collected>> {
  Sink::from_subscriber_factory(|| {
    let collector = Arc::new(Collected::default());
    (collector.clone(), collector)
  })
}

fn wait_until(system: &mut ActorSystem, mut done: impl FnMut() -> bool) {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while !done() && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
}

fn seen(system: &mut ActorSystem, collector: &Collected) -> Vec<i32> {
  wait_until(system, || collector.completed.load(Ordering::SeqCst));
  assert!(collector.completed.load(Ordering::SeqCst), "the stream did not complete");
  collector.items.lock().unwrap().clone()
}

#[derive(Clone)]
struct CountingSource {
  items: Vec<i32>,
  mat_counter: Arc<AtomicUsize>,
}

struct VecOut {
  items: Vec<i32>,
  index: usize,
}

impl OutHandler for VecOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(&val) = self.items.get(self.index) {
      self.index += 1;
      cx.push(OutletId::new(0), val).map_err(StreamError::from_protocol)
    } else {
      cx.complete(OutletId::new(0));
      Ok(())
    }
  }
}

impl GraphStage for CountingSource {
  type Mat = usize;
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
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let id = self.mat_counter.fetch_add(1, Ordering::SeqCst) + 1;
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_out_handler(0, Box::new(VecOut { items: self.items.clone(), index: 0 }));
    Ok((logic, id))
  }
}

struct CollectIn {
  out: Arc<Mutex<Vec<i32>>>,
}

impl InHandler for CollectIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let val = cx.grab::<i32>(InletId::new(0))?;
    self.out.lock().unwrap().push(val);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

struct CollectSink;

impl GraphStage for CollectSink {
  type Mat = Arc<Mutex<Vec<i32>>>;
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
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let out = Arc::new(Mutex::new(Vec::new()));
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(CollectIn { out: out.clone() }));
    Ok((logic, out))
  }
}

/// A counter that resets to 0 on `Clone` so disjoint field captures cannot hide copied functions.
struct ResetOnCloneCounter(Arc<AtomicUsize>);

impl ResetOnCloneCounter {
  fn new() -> Self {
    Self(Arc::new(AtomicUsize::new(0)))
  }

  fn next(&self) -> usize {
    self.0.fetch_add(1, Ordering::SeqCst) + 1
  }
}

impl Clone for ResetOnCloneCounter {
  fn clone(&self) -> Self {
    Self::new()
  }
}

#[test]
fn closed_graph_materializes_multiple_times_with_independent_values_and_state() {
  let mat_counter = Arc::new(AtomicUsize::new(0));
  let mut b = GraphDsl::new();
  let (src, src_mat) = b.add_mat(CountingSource { items: vec![10, 20, 30], mat_counter });
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.connect(src, sink).unwrap();
  let root = b.combine(src_mat, sink_mat, |id, out| (id, out)).unwrap();
  let graph = b.build(root).unwrap();

  let cloned = graph.clone();
  let (mut interp1, (id1, out1)) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  let (mut interp2, (id2, out2)) = cloned.materialize(&MaterializationEnv::empty()).unwrap();
  interp1.init();
  interp1.execute(LIMIT);
  interp2.init();
  interp2.execute(LIMIT);

  assert_eq!((id1, id2), (1, 2));
  assert_eq!(*out1.lock().unwrap(), vec![10, 20, 30]);
  assert_eq!(*out2.lock().unwrap(), vec![10, 20, 30]);
  assert!(!Arc::ptr_eq(&out1, &out2), "each materialization must produce its own collector");
}

#[test]
fn partial_graph_embedded_twice_renumbers_ports_and_runs_discarded_branches() {
  let discarded_ran = Arc::new(AtomicUsize::new(0));
  let flag = discarded_ran.clone();
  let partial = PartialGraph::create(move |b| {
    let map = b.add(TypedFlow::new(MapStage::new(|x: i32| x + 1)));
    let empty = b.not_used();
    let f = flag;
    let side = b.map(empty, move |NotUsed| {
      f.fetch_add(1, Ordering::SeqCst);
    })?;
    b.discard(side)?;
    let root = b.not_used();
    Ok((FlowShape::new(map.inlet(), map.outlet()), root))
  })
  .unwrap();

  let mut b = GraphDsl::new();
  let (src, _) = b.add_mat(CountingSource { items: vec![1, 2], mat_counter: Arc::new(AtomicUsize::new(0)) });
  let (p1, m1) = b.add_partial(&partial);
  let (p2, m2) = b.add_partial(&partial);
  b.discard(m1).unwrap();
  b.discard(m2).unwrap();
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.connect(src, p1.inlet()).unwrap();
  b.connect(p1.outlet(), p2.inlet()).unwrap();
  b.connect(p2.outlet(), sink).unwrap();

  let graph = b.build(sink_mat).unwrap();
  assert_eq!(discarded_ran.load(Ordering::SeqCst), 0, "transforms must not run at assembly time");
  let (mut interp, out) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  assert_eq!(discarded_ran.load(Ordering::SeqCst), 2, "discarded branch runs once per embedding");
  interp.init();
  interp.execute(LIMIT);
  assert_eq!(*out.lock().unwrap(), vec![3, 4]);
}

#[test]
fn shared_user_function_is_not_cloned_across_materializations() {
  let counter = ResetOnCloneCounter::new();
  let map = MapStage::new(move |x: i32| x + counter.next() as i32);
  let mut b = GraphDsl::new();
  let (src, src_mat) = b.add_mat(CountingSource { items: vec![0, 0], mat_counter: Arc::new(AtomicUsize::new(0)) });
  b.discard(src_mat).unwrap();
  let stage = b.add(TypedFlow::new(map));
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.connect(src, stage.inlet()).unwrap();
  b.connect(stage.outlet(), sink).unwrap();
  let graph = b.build(sink_mat).unwrap();

  let (mut i1, out1) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  i1.init();
  i1.execute(LIMIT);
  let (mut i2, out2) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  i2.init();
  i2.execute(LIMIT);

  assert_eq!(*out1.lock().unwrap(), vec![1, 2]);
  assert_eq!(*out2.lock().unwrap(), vec![3, 4]);
}

#[test]
fn unique_and_shared_kill_switch_materialized_values_and_unstarted_listener_count() {
  let single = StageRef::from(TypedFlow::new(KillSwitches::single::<i32>()));
  let mut b = GraphDsl::new();
  let (src, src_mat) = b.add_mat(CountingSource { items: vec![1], mat_counter: Arc::new(AtomicUsize::new(0)) });
  b.discard(src_mat).unwrap();
  let (ks1, sw1) = b.add_mat::<TypedFlow<_>>(single.clone());
  let (ks2, sw2) = b.add_mat::<TypedFlow<_>>(single);
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.discard(sink_mat).unwrap();
  b.connect(src, ks1.inlet()).unwrap();
  b.connect(ks1.outlet(), ks2.inlet()).unwrap();
  b.connect(ks2.outlet(), sink).unwrap();
  let both = b.combine(sw1, sw2, |a: UniqueKillSwitch, b: UniqueKillSwitch| (a, b)).unwrap();
  let closed = b.build(both).unwrap();

  let (_, (a1, b1)) = closed.materialize(&MaterializationEnv::empty()).unwrap();
  let (_, (a2, b2)) = closed.materialize(&MaterializationEnv::empty()).unwrap();
  assert_eq!(a1.termination_signal().state(), TerminationState::Open);
  assert_eq!(b1.termination_signal().state(), TerminationState::Open);
  assert_eq!(a2.termination_signal().state(), TerminationState::Open);
  assert_eq!(b2.termination_signal().state(), TerminationState::Open);
  a1.shutdown();
  // Shutting down a1 must not affect b1, a2, or b2.
  assert_eq!(a1.termination_signal().state(), TerminationState::Signaled(SignalKind::Shutdown));
  assert_eq!(b1.termination_signal().state(), TerminationState::Open);
  assert_eq!(a2.termination_signal().state(), TerminationState::Open);
  assert_eq!(b2.termination_signal().state(), TerminationState::Open);
  b1.shutdown();
  a2.shutdown();
  b2.shutdown();

  // SharedKillSwitch: unstarted interpreter leaves listener_count == 0 while alive and after drop.
  let shared = KillSwitches::shared("shared");
  let shared_stage = shared.flow::<i32>();
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let cx = CreateContext::new(&attrs, &env);
  let (unstarted_logic, returned_sw): (StageLogic, SharedKillSwitch) =
    shared_stage.create_logic_and_materialized_value(0, 1, &cx).unwrap();
  assert_eq!(returned_sw, shared);
  assert_eq!(shared.termination_signal().listener_count(), 0, "unstarted logic must not register");
  drop(unstarted_logic);
  assert_eq!(shared.termination_signal().listener_count(), 0);
}

#[test]
fn actor_ref_source_registers_in_each_materialization_env_supervisor() {
  let (_sys1, sup1) = TestSystem::start("blueprint-reuse-env-1");
  let (_sys2, sup2) = TestSystem::start("blueprint-reuse-env-2");
  let source =
    ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 4, OverflowStrategy::Fail);

  let env1 = MaterializationEnv::empty().with_supervisor(sup1.clone());
  let env2 = MaterializationEnv::empty().with_supervisor(sup2.clone());
  let attrs = Attributes::none();

  let (_, ref1) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env1)).unwrap();
  let (_, ref2) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env2)).unwrap();
  assert_ne!(ref1.path(), ref2.path());
  assert_eq!(ref1.path().parent(), sup1.actor_ref().path());
  assert_eq!(ref2.path().parent(), sup2.actor_ref().path());

  let empty_env = MaterializationEnv::empty();
  let err = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &empty_env)).err().unwrap();
  assert!(err.to_string().contains("StreamSupervisor"), "unexpected error: {err}");
}

/// `<~ fanIn` wires the outlet and keeps every failure of the search for an inlet for the next arrow
/// (`Graph.scala:1913-1919`). An inlet that the builder does not have is such a failure.
#[test]
fn unknown_inlet_of_a_fan_in_is_reported_at_the_next_reverse_arrow() {
  let mut b = GraphDsl::new();
  let [first, second] = [1, 2].map(|_| b.add(TypedFlow::new(MapStage::new(|x: i32| x))));
  let fan_in = UniformFanInShape::new(vec![Inlet::<i32>::new(99, 0)], first.outlet());
  let error = b.to(second.inlet()).from_fan_in(&fan_in).unwrap().from(second.outlet()).err();
  assert_eq!(error, Some(GraphWiringError::UnknownPort));
  assert!(b.is_outlet_wired(first.outlet()));
  assert!(!b.is_outlet_wired(second.outlet()));
}

#[test]
fn graph_dsl_rejects_open_port_mismatch_unknown_port_and_foreign_mat() {
  // Open-port mismatch in build_partial
  let mut b = GraphDsl::new();
  let map = b.add(TypedFlow::new(MapStage::new(|x: i32| x)));
  let root = b.not_used();
  assert_eq!(b.build_partial(map.inlet(), root).err(), Some(GraphWiringError::UnwiredPort));

  // Unknown port in connect
  let mut b = GraphDsl::new();
  let map = b.add(TypedFlow::new(MapStage::new(|x: i32| x)));
  let bogus_inlet = Inlet::<i32>::new(99, 0);
  assert_eq!(b.connect(map.outlet(), bogus_inlet).err(), Some(GraphWiringError::UnknownPort));

  // Every arrow at an unknown port fails and leaves the builder usable
  let bogus_outlet = Outlet::<i32>::new(map.outlet().stage(), 1);
  assert_eq!(b.connect(bogus_outlet, map.inlet()).err(), Some(GraphWiringError::UnknownPort));
  let fan_in = UniformFanInShape::new(vec![bogus_inlet], map.outlet());
  assert_eq!(b.connect_to_fan_in(map.outlet(), &fan_in).err(), Some(GraphWiringError::UnknownPort));
  let fan_out = UniformFanOutShape::new(map.inlet(), vec![bogus_outlet]);
  assert_eq!(b.connect_from_fan_out(&fan_out, map.inlet()).err(), Some(GraphWiringError::UnknownPort));
  // A fragment that failed to build does not touch the builder that it is added to
  let failed = GraphFragment::<Inlet<i32>, NotUsed>::new(|b| {
    let map = b.add(TypedFlow::new(MapStage::new(|x: i32| x)));
    Ok((map.inlet(), b.not_used()))
  });
  assert_eq!(failed.add_to(&mut b).err(), Some(GraphWiringError::UnwiredPort));
  assert_eq!(b.stage_count(), 1);
  b.connect(map.outlet(), map.inlet()).unwrap();
  // The outlet is wired now, and Pekko looks at it first (`Graph.scala:1718-1721`)
  assert_eq!(b.connect(map.outlet(), bogus_inlet).unwrap_err().to_string(), "[Map.out] is already connected");
  b.build_closed().unwrap();

  // Foreign Mat value rejected by map, combine, discard, build
  let mut b1 = GraphDsl::new();
  let mut b2 = GraphDsl::new();
  let foreign1 = b2.not_used();
  assert_eq!(b1.map(foreign1, |NotUsed| 1_i32).err(), Some(GraphWiringError::ForeignMatValue));
  let foreign2 = b2.not_used();
  let local = b1.not_used();
  assert_eq!(b1.combine(local, foreign2, |_, _| ()).err(), Some(GraphWiringError::ForeignMatValue));
  let foreign3 = b2.not_used();
  assert_eq!(b1.discard(foreign3).err(), Some(GraphWiringError::ForeignMatValue));
  let foreign4 = b2.not_used();
  assert_eq!(b1.build(foreign4).err(), Some(GraphWiringError::ForeignMatValue));
}

#[test]
fn blueprints_release_captured_arcs_and_survive_reentrant_drop() {
  let token = Arc::new(());
  let weak = Arc::downgrade(&token);

  {
    let captured = token.clone();
    let map = MapStage::new(move |x: i32| {
      let _keep = &captured;
      x + 1
    });
    let mut b = GraphDsl::new();
    let src = b.add(CountingSource { items: vec![1], mat_counter: Arc::new(AtomicUsize::new(0)) });
    let stage = b.add(TypedFlow::new(map));
    let sink = b.add(CollectSink);
    b.connect(src, stage.inlet()).unwrap();
    b.connect(stage.outlet(), sink).unwrap();
    let closed = b.build_closed().unwrap();
    let (mut interp, _) = closed.materialize(&MaterializationEnv::empty()).unwrap();
    interp.init();
    interp.execute(LIMIT);
  }
  drop(token);
  assert!(weak.upgrade().is_none(), "blueprint and interpreter must release all captured Arcs");

  // DSL Source / Flow / Sink / RunnableGraph reuse + Arc release
  let dsl_token = Arc::new(());
  let dsl_weak = Arc::downgrade(&dsl_token);
  let (mut system, supervisor) = TestSystem::start("DslBlueprintReuse");
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  {
    let captured = dsl_token.clone();
    let flow = Flow::from_function(move |x: i32| {
      let _keep = &captured;
      x * 2
    })
    .map_materialized_value(|NotUsed| "mat");
    let runnable = Source::single(21).via_mat(flow.clone(), Keep::right).to_mat(collected(), Keep::both);
    let again = runnable.clone();
    for graph in [runnable, again] {
      let (label, items) = graph.run(&mat).expect("the graph runs");
      assert_eq!((label, seen(&mut system, &items)), ("mat", vec![42]));
    }
    let (label, items) =
      Source::single(10).via_mat(flow, Keep::right).to_mat(collected(), Keep::both).run(&mat).expect("the flow runs");
    assert_eq!((label, seen(&mut system, &items)), ("mat", vec![20]));
  }
  drop(dsl_token);
  wait_until(&mut system, || dsl_weak.upgrade().is_none());
  assert!(dsl_weak.upgrade().is_none(), "DSL blueprints must release all captured Arcs");
}

#[test]
fn dsl_flow_from_materializer_supports_a_materialized_value_that_is_not_clone() {
  struct Ticket(usize);

  let next = Arc::new(AtomicUsize::new(1));
  let flow = Flow::<i32, i32, _>::from_materializer(move |_, _| {
    let id = next.fetch_add(1, Ordering::SeqCst);
    Ok(Flow::from_function(|x: i32| x + 10).map_materialized_value(move |NotUsed| Ticket(id)))
  });

  let (mut system, supervisor) = TestSystem::start("DslTicket");
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  for (element, id) in [(1, 1), (2, 2)] {
    let graph = Source::single(element).via_mat(flow.clone(), Keep::right).to_mat(collected(), Keep::both);
    let (ticket, items) = graph.run(&mat).expect("the flow runs");
    assert_eq!(seen(&mut system, &items), [element + 10]);
    let ticket = ticket.take_value().expect("the flow was created").expect("the factory succeeds");
    assert_eq!(ticket.0, id);
  }
}

#[test]
fn map_async_and_unordered_inherit_supervision_attribute_via_typed_flow() {
  let ordered_stage =
    MapAsyncStage::new(
      2,
      |x: i32| {
        if x == 2 {
          Err(StreamError::from_message("boom-2"))
        } else {
          Ok(async move { Ok(x) })
        }
      },
    )
    .unwrap();
  let mut b = GraphDsl::new();
  let src = b.add(CountingSource { items: vec![1, 2, 3], mat_counter: Arc::new(AtomicUsize::new(0)) });
  let flow = b.add_with_attributes(
    TypedFlow::new(ordered_stage),
    Attributes::supervision_strategy(SupervisionDecider::resuming()),
  );
  let (sink, collected) = b.add_mat(CollectSink);
  b.connect(src, flow.inlet()).unwrap();
  b.connect(flow.outlet(), sink).unwrap();
  let closed = b.build(collected).unwrap();
  let (mut interp, out) = closed.materialize(&MaterializationEnv::empty()).unwrap();
  interp.init();
  interp.execute(LIMIT);
  interp.run_async_inputs(usize::MAX, LIMIT);
  assert_eq!(*out.lock().unwrap(), vec![1, 3]);

  let unordered_stage = MapAsyncUnorderedStage::new(2, |x: i32| {
    if x == 2 {
      Err(StreamError::from_message("boom-2"))
    } else {
      Ok(async move { Ok(x) })
    }
  })
  .unwrap();
  let mut b2 = GraphDsl::new();
  let src2 = b2.add(CountingSource { items: vec![1, 2, 3], mat_counter: Arc::new(AtomicUsize::new(0)) });
  let flow2 = b2.add_with_attributes(
    TypedFlow::new(unordered_stage),
    Attributes::supervision_strategy(SupervisionDecider::resuming()),
  );
  let (sink2, collected2) = b2.add_mat(CollectSink);
  b2.connect(src2, flow2.inlet()).unwrap();
  b2.connect(flow2.outlet(), sink2).unwrap();
  let closed2 = b2.build(collected2).unwrap();
  let (mut interp2, out2) = closed2.materialize(&MaterializationEnv::empty()).unwrap();
  interp2.init();
  interp2.execute(LIMIT);
  interp2.run_async_inputs(usize::MAX, LIMIT);
  let mut items = out2.lock().unwrap().clone();
  items.sort_unstable();
  assert_eq!(items, vec![1, 3]);
}

struct FailObservingSink {
  failed: Arc<Mutex<Option<String>>>,
  cancel_immediately: bool,
}

impl GraphStage for FailObservingSink {
  type Mat = Arc<Mutex<Option<String>>>;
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
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    struct Handler(Arc<Mutex<Option<String>>>);
    impl InHandler for Handler {
      fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        let _ = cx.grab::<i32>(InletId::new(0))?;
        cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
      }

      fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
        *self.0.lock().unwrap() = Some(error.to_string());
        cx.fail_stage(error);
        Ok(())
      }
    }
    let failed = self.failed.clone();
    let cancel_immediately = self.cancel_immediately;
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_pre_start(move |cx| {
      if cancel_immediately {
        cx.cancel(InletId::new(0), None);
        Ok(())
      } else {
        cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
      }
    });
    logic.set_in_handler(0, Box::new(Handler(failed.clone())));
    Ok((logic, failed))
  }
}

#[test]
fn broadcast_honors_fail_stage_cancellation_strategy_attribute() {
  let mut b = GraphDsl::new();
  let src = b.add(CountingSource { items: vec![1, 2], mat_counter: Arc::new(AtomicUsize::new(0)) });
  let bcast = b.add_with_attributes(
    Broadcast::<i32>::new(2, true).unwrap(),
    Attributes::cancellation_strategy(CancellationStrategy::FailStage),
  );
  let cancel_sink = b.add(FailObservingSink { failed: Arc::new(Mutex::new(None)), cancel_immediately: true });
  let (obs_sink, failed) =
    b.add_mat(FailObservingSink { failed: Arc::new(Mutex::new(None)), cancel_immediately: false });
  b.connect(src, bcast.inlet()).unwrap();
  b.connect(bcast.outlets()[0], cancel_sink).unwrap();
  b.connect(bcast.outlets()[1], obs_sink).unwrap();
  let closed = b.build(failed).unwrap();

  let (mut interp, failed_slot) = closed.materialize(&MaterializationEnv::empty()).unwrap();
  interp.init();
  interp.execute(LIMIT);
  assert!(failed_slot.lock().unwrap().is_some(), "FailStage must fail remaining broadcast downstream on cancel(None)");
}

#[test]
fn recover_source_is_lazy_pulls_one_element_per_demand_and_honors_supervision() {
  let factory_calls = Arc::new(AtomicUsize::new(0));
  let next_calls = Arc::new(AtomicUsize::new(0));
  let fc = factory_calls.clone();
  let nc = next_calls.clone();

  struct CountingPanicIter {
    idx: usize,
    next_calls: Arc<AtomicUsize>,
    panic_on_first: bool,
  }

  impl Iterator for CountingPanicIter {
    type Item = i32;

    fn next(&mut self) -> Option<Self::Item> {
      self.next_calls.fetch_add(1, Ordering::SeqCst);
      self.idx += 1;
      assert!(!(self.panic_on_first && self.idx == 1), "first-item-boom");
      if self.idx <= 3 {
        Some(self.idx as i32)
      } else {
        None
      }
    }
  }

  // 1. Lazy factory + single next() per pull
  let lazy_src = RecoverSource::from_iterator(move || {
    fc.fetch_add(1, Ordering::SeqCst);
    CountingPanicIter { idx: 0, next_calls: nc.clone(), panic_on_first: false }
  });
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let (src_logic, _) = lazy_src.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  assert_eq!(factory_calls.load(Ordering::SeqCst), 0, "factory must not run before first demand");

  let received = Arc::new(Mutex::new(Vec::new()));
  struct OnePullIn(Arc<Mutex<Vec<i32>>>);
  impl InHandler for OnePullIn {
    fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      let elem = cx.grab::<i32>(InletId::new(0))?;
      self.0.lock().unwrap().push(elem);
      Ok(())
    }
  }
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(OnePullIn(received.clone())));
  let mut interp = GraphInterpreter::new(vec![src_logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interp.init();
  interp.execute(LIMIT);
  assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
  assert_eq!(next_calls.load(Ordering::SeqCst), 1, "first demand must call next() only once");
  assert_eq!(*received.lock().unwrap(), vec![1]);

  // 2. Inherited Resume supervision skips panicking first next() and yields remaining items
  let nc2 = Arc::new(AtomicUsize::new(0));
  let nc2_inner = nc2;
  let panic_src = RecoverSource::from_iterator(move || CountingPanicIter {
    idx: 0,
    next_calls: nc2_inner.clone(),
    panic_on_first: true,
  });
  let resume_attrs = Attributes::supervision_strategy(SupervisionDecider::resuming());
  let (src_logic2, _) =
    panic_src.create_logic_and_materialized_value(0, &CreateContext::new(&resume_attrs, &env)).unwrap();
  let collected = Arc::new(Mutex::new(Vec::new()));
  let mut sink2 = StageLogic::new(vec![0], vec![]);
  sink2.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink2.set_in_handler(0, Box::new(CollectIn { out: collected.clone() }));
  let mut interp2 = GraphInterpreter::new(vec![src_logic2, sink2], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interp2.init();
  interp2.execute(LIMIT);
  assert_eq!(*collected.lock().unwrap(), vec![2, 3]);
}

#[test]
fn recover_source_factory_panic_honors_stop_resume_and_restart_supervision() {
  #[derive(Default)]
  struct Observed {
    items: Vec<i32>,
    completed: bool,
    failed: Option<String>,
  }

  struct ObservingIn(Arc<Mutex<Observed>>);
  impl InHandler for ObservingIn {
    fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      let elem = cx.grab::<i32>(InletId::new(0))?;
      self.0.lock().unwrap().items.push(elem);
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
    }

    fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      self.0.lock().unwrap().completed = true;
      cx.complete_stage();
      Ok(())
    }

    fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
      self.0.lock().unwrap().failed = Some(error.to_string());
      cx.fail_stage(error);
      Ok(())
    }
  }

  let run_src = |src: &RecoverSource<i32>, decider: SupervisionDecider| -> Observed {
    let env = MaterializationEnv::empty();
    let attrs = Attributes::supervision_strategy(decider);
    let (src_logic, _) = src.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
    let obs = Arc::new(Mutex::new(Observed::default()));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    sink.set_in_handler(0, Box::new(ObservingIn(obs.clone())));
    let mut interp = GraphInterpreter::new(vec![src_logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interp.init();
    interp.execute(LIMIT);
    let guard = obs.lock().unwrap();
    Observed { items: guard.items.clone(), completed: guard.completed, failed: guard.failed.clone() }
  };

  // Stop: factory panic fails stage
  let always_fail_factory = RecoverSource::<i32>::from_iterator(|| -> Empty<i32> {
    panic!("factory-fail");
  });
  let obs_stop = run_src(&always_fail_factory, SupervisionDecider::stopping());
  assert!(obs_stop.failed.is_some());
  assert!(!obs_stop.completed);

  // Resume: factory panic completes stage immediately (Pekko IteratorSource.scala:58-60)
  let obs_resume = run_src(&always_fail_factory, SupervisionDecider::resuming());
  assert!(obs_resume.completed);
  assert!(obs_resume.failed.is_none());
  assert!(obs_resume.items.is_empty());

  // Restart (recover on retry): first factory call panics, second succeeds
  let attempt = Arc::new(AtomicUsize::new(0));
  let a = attempt.clone();
  let flaky_factory = RecoverSource::<i32>::from_iterator(move || {
    let n = a.fetch_add(1, Ordering::SeqCst);
    assert!(n != 0, "first-factory-boom");
    vec![10, 20].into_iter()
  });
  let obs_restart_ok = run_src(&flaky_factory, SupervisionDecider::restarting());
  assert_eq!(attempt.load(Ordering::SeqCst), 2);
  assert!(obs_restart_ok.completed);
  assert!(obs_restart_ok.failed.is_none());
  assert_eq!(obs_restart_ok.items, vec![10, 20]);

  // Restart (fail on second panic): fails after one retry without looping
  let fail_calls = Arc::new(AtomicUsize::new(0));
  let fc = fail_calls.clone();
  let double_fail_factory = RecoverSource::<i32>::from_iterator(move || -> Empty<i32> {
    fc.fetch_add(1, Ordering::SeqCst);
    panic!("always-factory-boom");
  });
  let obs_restart_fail = run_src(&double_fail_factory, SupervisionDecider::restarting());
  assert_eq!(fail_calls.load(Ordering::SeqCst), 2);
  assert!(obs_restart_fail.failed.is_some());
  assert!(!obs_restart_fail.completed);
}

#[test]
fn recover_source_single_and_from_vec_complete_immediately_on_last_element() {
  #[derive(Default)]
  struct DemandState {
    items: Vec<i32>,
    completed: bool,
  }

  struct ExactDemandIn {
    remaining_pulls: usize,
    state: Arc<Mutex<DemandState>>,
  }

  impl InHandler for ExactDemandIn {
    fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      let elem = cx.grab::<i32>(InletId::new(0))?;
      self.state.lock().unwrap().items.push(elem);
      if self.remaining_pulls > 0 {
        self.remaining_pulls -= 1;
        cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
      }
      Ok(())
    }

    fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      self.state.lock().unwrap().completed = true;
      cx.complete_stage();
      Ok(())
    }
  }

  let run_exact_pulls = |src: &RecoverSource<i32>, pulls: usize| -> (Vec<i32>, bool) {
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let (src_logic, _) = src.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
    let state = Arc::new(Mutex::new(DemandState::default()));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    sink.set_in_handler(0, Box::new(ExactDemandIn { remaining_pulls: pulls.saturating_sub(1), state: state.clone() }));
    let mut interp = GraphInterpreter::new(vec![src_logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interp.init();
    interp.execute(LIMIT);
    let guard = state.lock().unwrap();
    (guard.items.clone(), guard.completed)
  };

  // single(1): 1 pull delivers 1 AND completes immediately
  let single_src = RecoverSource::single(1_i32);
  assert_eq!(run_exact_pulls(&single_src, 1), (vec![1], true));

  // from_vec([1, 2]): 1 pull delivers 1 (still open); 2 pulls deliver [1, 2] AND complete immediately
  let vec_src = RecoverSource::from_vec(vec![1_i32, 2]);
  assert_eq!(run_exact_pulls(&vec_src, 1), (vec![1], false));
  assert_eq!(run_exact_pulls(&vec_src, 2), (vec![1, 2], true));

  let iter_src = RecoverSource::from_iterator(|| [11, 23].into_iter());
  assert_eq!(run_exact_pulls(&iter_src, 1), (vec![11], false));
  assert_eq!(run_exact_pulls(&iter_src, 2), (vec![11, 23], true));

  let filtered = RecoverSource::from_iterator(|| [11, 23].into_iter().filter(|_| true));
  assert_eq!(run_exact_pulls(&filtered, 1), (vec![11], false));
  assert_eq!(run_exact_pulls(&filtered, 2), (vec![11, 23], true));

  struct UnavailableHint(Option<i32>);

  impl Iterator for UnavailableHint {
    type Item = i32;

    fn next(&mut self) -> Option<i32> {
      self.0.take()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
      panic!("no size hint")
    }
  }

  let unavailable = RecoverSource::from_iterator(|| UnavailableHint(Some(11)));
  assert_eq!(run_exact_pulls(&unavailable, 1), (vec![11], false));
  assert_eq!(run_exact_pulls(&unavailable, 2), (vec![11], true));
}

#[test]
fn recover_source_repeated_next_panics_fail_without_infinite_loop() {
  struct AlwaysPanicNextIter(Arc<AtomicUsize>);
  impl Iterator for AlwaysPanicNextIter {
    type Item = i32;

    fn next(&mut self) -> Option<Self::Item> {
      self.0.fetch_add(1, Ordering::SeqCst);
      panic!("repeat-next-boom");
    }
  }

  struct FailCaptureIn(Arc<Mutex<Option<String>>>);
  impl InHandler for FailCaptureIn {
    fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      let _ = cx.grab::<i32>(InletId::new(0))?;
      Ok(())
    }

    fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
      *self.0.lock().unwrap() = Some(error.to_string());
      cx.fail_stage(error);
      Ok(())
    }
  }

  for decider in [SupervisionDecider::resuming(), SupervisionDecider::restarting()] {
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    let src = RecoverSource::<i32>::from_iterator(move || AlwaysPanicNextIter(c.clone()));
    let env = MaterializationEnv::empty();
    let attrs = Attributes::supervision_strategy(decider);
    let (src_logic, _) = src.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
    let failed = Arc::new(Mutex::new(None));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    sink.set_in_handler(0, Box::new(FailCaptureIn(failed.clone())));
    let mut interp = GraphInterpreter::new(vec![src_logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interp.init();
    interp.execute(LIMIT);
    assert_eq!(calls.load(Ordering::SeqCst), 2, "must bound retries to 1 attempt without looping");
    assert!(failed.lock().unwrap().is_some(), "repeated next() panics must fail stage cleanly");
  }
}

#[test]
fn expand_stage_and_recover_source_finite_catch_clone_panic() {
  struct PanicClone;

  impl Clone for PanicClone {
    fn clone(&self) -> Self {
      panic!("clone-boom");
    }
  }

  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let cx = CreateContext::new(&attrs, &env);

  let expand = ExpandStage::extrapolate(|x: &PanicClone| repeat(x.clone()), Some(PanicClone));
  let err = expand.create_logic_and_materialized_value(0, 1, &cx).err().expect("clone panic must return Err");
  assert!(err.to_string().contains("clone-boom"), "unexpected error: {err}");

  let single = RecoverSource::single(PanicClone);
  let err = single.create_logic_and_materialized_value(0, &cx).err().expect("single clone panic must return Err");
  assert!(err.to_string().contains("clone-boom"), "unexpected error: {err}");

  let from_vec = RecoverSource::from_vec(vec![PanicClone]);
  let err = from_vec.create_logic_and_materialized_value(0, &cx).err().expect("from_vec clone panic must return Err");
  assert!(err.to_string().contains("clone-boom"), "unexpected error: {err}");
}
