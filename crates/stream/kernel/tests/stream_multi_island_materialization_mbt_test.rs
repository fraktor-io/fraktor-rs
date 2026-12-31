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

//! 1:1 real-path MBT replay of `stream_multi_island_materialization.qnt` and behavior tests for
//! multi-island actor hosting in `StreamMaterializer::materialize_graph` (#888).

extern crate fraktor_actor;

mod support {
  mod stream_mbt;
  mod test_time;
  pub(super) use stream_mbt::{load, mismatch, Mismatch, Row};
  pub(super) use test_time::TestTime;
}

use std::{
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerHandler, TimerKey},
  attributes::{Attributes, DispatcherAttribute},
  error::StreamError,
  graph_ops::{ClosedGraph, GraphDsl, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
};
use serde::Deserialize;
use support::{load, mismatch, Mismatch, Row, TestTime};

const DISP_A: &str = "island-alpha-disp";
const DISP_B: &str = "island-beta-disp";
const MISSING_DISP: &str = "missing-island-disp";
const TIMER_KEY: TimerKey = TimerKey::new(7);
const TIMER_DELAY: Duration = Duration::from_millis(10);
const WAIT_TIMEOUT: Duration = Duration::from_secs(3);
const POLL_STEP: Duration = Duration::from_millis(2);
const IN0: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  ConfigureBadSecondDispatcher,
  MaterializeGraphOk,
  MaterializeGraphFailRollback,
  PushCrossIslandElement,
  StopIsland0,
  FireIsland1Timer,
  StopIsland1,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  bad_second_dispatcher: bool,
  materialized: bool,
  mat_failed: bool,
  retained_islands: i64,
  i0_timers: i64,
  i1_timers: i64,
  i0_stopped: bool,
  i1_stopped: bool,
  i1_timer_fired: bool,
  delivered: i64,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
struct Snapshot {
  st: State,
}

#[derive(Clone, Default)]
struct CountingExecutor(Arc<AtomicUsize>);

impl DispatcherExecutor for CountingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.fetch_add(1, SeqCst);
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

struct FlagTimerHandler(Arc<AtomicBool>);

impl TimerHandler for FlagTimerHandler {
  fn on_timer(&mut self, _: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    self.0.store(true, SeqCst);
    Ok(())
  }
}

#[derive(Clone)]
struct TimedSourceStage {
  registry_slot: Arc<Mutex<Option<StageTimerRegistry>>>,
  timer_fired: Arc<AtomicBool>,
  stopped: Arc<AtomicBool>,
  cancelled: Arc<AtomicBool>,
  pulled: Arc<AtomicBool>,
  schedule_on_create: bool,
}

impl OutHandler for TimedSourceStage {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.pulled.store(true, SeqCst);
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    self.cancelled.store(true, SeqCst);
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for TimedSourceStage {
  type Shape = Outlet<i32>;
  type Mat = AsyncCallback<Option<i32>>;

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
    outs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), outs);
    logic.set_out_handler(0, Box::new(self.clone()));
    let timers = cx.env().timers().cloned();
    if let Some(ref reg) = timers {
      *self.registry_slot.lock().unwrap() = Some(reg.clone());
      reg.attach(0, Box::new(FlagTimerHandler(self.timer_fired.clone())));
      if self.schedule_on_create {
        reg.stage_timers(0).schedule_once(TIMER_KEY, TIMER_DELAY).expect("the timer is scheduled");
      }
    }
    let reg_for_start = timers;
    let schedule_on_create = self.schedule_on_create;
    logic.set_pre_start(move |scx| {
      scx.set_keep_going(true);
      if !schedule_on_create {
        if let Some(ref reg) = reg_for_start {
          reg.stage_timers(0).schedule_once(TIMER_KEY, TIMER_DELAY).expect("the timer is scheduled");
        }
      }
      Ok(())
    });
    let stopped = self.stopped.clone();
    logic.set_post_stop(move || {
      stopped.store(true, SeqCst);
    });
    let cb = logic.async_callback(|scx, cmd: Option<i32>| {
      match cmd {
        | Some(v) => scx.push(OUT0, v).map_err(StreamError::from_protocol)?,
        | None => scx.complete_stage(),
      }
      Ok(())
    });
    Ok((logic, cb))
  }
}

#[derive(Clone)]
struct TimedSinkStage {
  registry_slot: Arc<Mutex<Option<StageTimerRegistry>>>,
  timer_fired: Arc<AtomicBool>,
  stopped: Arc<AtomicBool>,
  received: Arc<Mutex<Vec<i32>>>,
  keep_going: bool,
}

impl InHandler for TimedSinkStage {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value: i32 = cx.grab(IN0)?;
    self.received.lock().unwrap().push(value);
    cx.pull(IN0).map_err(StreamError::from_protocol)?;
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.keep_going {
      cx.complete_stage();
    }
    Ok(())
  }
}

impl GraphStage for TimedSinkStage {
  type Shape = Inlet<i32>;
  type Mat = AsyncCallback<bool>;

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
    _: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(ins, Vec::new());
    logic.set_in_handler(0, Box::new(self.clone()));
    let timers = cx.env().timers().cloned();
    if let Some(ref reg) = timers {
      *self.registry_slot.lock().unwrap() = Some(reg.clone());
      reg.attach(0, Box::new(FlagTimerHandler(self.timer_fired.clone())));
      reg.stage_timers(0).schedule_once(TIMER_KEY, TIMER_DELAY).expect("the timer is scheduled");
    }
    let keep_going = self.keep_going;
    logic.set_pre_start(move |scx| {
      scx.set_keep_going(keep_going);
      scx.pull(IN0).map_err(StreamError::from_protocol)?;
      Ok(())
    });
    let stopped = self.stopped.clone();
    logic.set_post_stop(move || {
      stopped.store(true, SeqCst);
    });
    let cb = logic.async_callback(|scx, cancel_inlet: bool| {
      if cancel_inlet && !scx.is_closed_in(IN0) {
        scx.cancel(IN0, None);
      }
      scx.complete_stage();
      Ok(())
    });
    Ok((logic, cb))
  }
}

#[derive(Clone)]
struct DoublingFlow;

impl InHandler for DoublingFlow {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value: i32 = cx.grab(IN0)?;
    cx.push(OUT0, value * 2).map_err(StreamError::from_protocol)?;
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }
}

impl OutHandler for DoublingFlow {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN0).map_err(StreamError::from_protocol)?;
    Ok(())
  }
}

impl GraphStage for DoublingFlow {
  type Shape = (Inlet<i32>, Outlet<i32>);
  type Mat = ();

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    (Inlet::new(stage, 0), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, ()), StreamError> {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Self));
    logic.set_out_handler(0, Box::new(Self));
    Ok((logic, ()))
  }
}

fn setup_system(
  name: &str,
) -> (ActorSystem, StreamSupervisor, StreamMaterializer, Arc<ManualClock>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
  let boundary = Arc::new(ChannelBoundary::new());
  let count_a = Arc::new(AtomicUsize::new(0));
  let count_b = Arc::new(AtomicUsize::new(0));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(DISP_A, Arc::new(CountingExecutor(count_a.clone())), Throughput::new(5))
    .with_executor(DISP_B, Arc::new(CountingExecutor(count_b.clone())), Throughput::new(5));
  // The timers of a hosted island are tasks of the scheduler of the system
  // (`PhasedFusingActorMaterializer.scala:460-473`), so the scheduler reads the clock of the test too.
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(ClockSetup::new(clock.clone()));
  let sys = ActorSystem::with_setup(name, boundary, setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup).with_clock(SharedClock::new(clock.clone()));
  (sys, sup, mat, clock, count_a, count_b)
}

fn wait_until(sys: &mut ActorSystem, mut cond: impl FnMut() -> bool, what: &str) {
  let deadline = Instant::now() + TestTime::dilated(WAIT_TIMEOUT);
  while !cond() {
    sys.run_until_idle();
    if cond() {
      return;
    }
    assert!(Instant::now() < deadline, "timed out waiting for: {what}");
    thread::sleep(TestTime::dilated(POLL_STEP));
  }
}

/// Lets the time of `clock` pass until the timer that sets `fired` has run. One step of the clock is not
/// enough: the thread of the scheduler counts the delay of a task from the moment it takes the task in
/// (`LightArrayRevolverScheduler.scala:285-305`), and that may be after the step.
fn wait_for_timer(sys: &mut ActorSystem, clock: &ManualClock, fired: &AtomicBool, what: &str) {
  let time_passes = || {
    clock.advance(TIMER_DELAY);
    fired.load(SeqCst)
  };
  wait_until(sys, time_passes, what);
}

struct MbtHarness {
  sys: ActorSystem,
  _sup: StreamSupervisor,
  mat: StreamMaterializer,
  clock: Arc<ManualClock>,
  bad_second_dispatcher: bool,
  materialized: bool,
  mat_failed: bool,
  i0_reg: Arc<Mutex<Option<StageTimerRegistry>>>,
  i1_reg: Arc<Mutex<Option<StageTimerRegistry>>>,
  i0_stopped: Arc<AtomicBool>,
  i1_stopped: Arc<AtomicBool>,
  i0_pulled: Arc<AtomicBool>,
  i1_timer_fired: Arc<AtomicBool>,
  received: Arc<Mutex<Vec<i32>>>,
  callbacks: Option<(AsyncCallback<Option<i32>>, AsyncCallback<bool>)>,
  next_elem: i32,
}

impl MbtHarness {
  fn new() -> Self {
    let (sys, sup, mat, clock, _, _) = setup_system("MultiIslandMbt");
    Self {
      sys,
      _sup: sup,
      mat,
      clock,
      bad_second_dispatcher: false,
      materialized: false,
      mat_failed: false,
      i0_reg: Arc::new(Mutex::new(None)),
      i1_reg: Arc::new(Mutex::new(None)),
      i0_stopped: Arc::new(AtomicBool::new(false)),
      i1_stopped: Arc::new(AtomicBool::new(false)),
      i0_pulled: Arc::new(AtomicBool::new(false)),
      i1_timer_fired: Arc::new(AtomicBool::new(false)),
      received: Arc::new(Mutex::new(Vec::new())),
      callbacks: None,
      next_elem: 1,
    }
  }

  fn build_two_island_graph(
    &self,
    second_dispatcher: &str,
  ) -> ClosedGraph<(AsyncCallback<Option<i32>>, AsyncCallback<bool>)> {
    let src = TimedSourceStage {
      registry_slot: self.i0_reg.clone(),
      timer_fired: Arc::new(AtomicBool::new(false)),
      stopped: self.i0_stopped.clone(),
      cancelled: Arc::new(AtomicBool::new(false)),
      pulled: self.i0_pulled.clone(),
      schedule_on_create: true,
    };
    let sink = TimedSinkStage {
      registry_slot: self.i1_reg.clone(),
      timer_fired: self.i1_timer_fired.clone(),
      stopped: self.i1_stopped.clone(),
      received: self.received.clone(),
      keep_going: true,
    };
    let mut b = GraphDsl::new();
    let (src_out, src_mat) = GraphFragment::from_stage(src)
      .async_boundary()
      .add_attributes(Attributes::dispatcher(DISP_A))
      .add_to(&mut b)
      .unwrap();
    let (sink_in, sink_mat) = GraphFragment::from_stage(sink)
      .async_boundary()
      .add_attributes(Attributes::dispatcher(second_dispatcher))
      .add_to(&mut b)
      .unwrap();
    b.connect(src_out, sink_in).unwrap();
    let root = b.combine(src_mat, sink_mat, |s, k| (s, k)).unwrap();
    let closed = b.build(root).unwrap();
    assert_eq!((closed.island_count(), closed.cross_island_edge_count()), (2, 1));
    closed
  }

  fn observe(&self) -> State {
    let i0_timers = self.i0_reg.lock().unwrap().as_ref().map_or(0, StageTimerRegistry::queued) as i64;
    let i1_timers = self.i1_reg.lock().unwrap().as_ref().map_or(0, StageTimerRegistry::queued) as i64;
    State {
      bad_second_dispatcher: self.bad_second_dispatcher,
      materialized: self.materialized,
      mat_failed: self.mat_failed,
      retained_islands: self.mat.retained_count() as i64,
      i0_timers,
      i1_timers,
      i0_stopped: self.i0_stopped.load(SeqCst),
      i1_stopped: self.i1_stopped.load(SeqCst),
      i1_timer_fired: self.i1_timer_fired.load(SeqCst),
      delivered: self.received.lock().unwrap().len() as i64,
    }
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::ConfigureBadSecondDispatcher => self.bad_second_dispatcher = true,
      | Action::MaterializeGraphOk => {
        let graph = self.build_two_island_graph(DISP_B);
        let cbs = self.mat.materialize_graph(&graph).expect("materialize 2-island graph");
        self.callbacks = Some(cbs);
        self.materialized = true;
        wait_until(&mut self.sys, || self.i0_pulled.load(SeqCst), "island 0 pulled across async boundary");
      },
      | Action::MaterializeGraphFailRollback => {
        let graph = self.build_two_island_graph(MISSING_DISP);
        assert!(self.mat.materialize_graph(&graph).is_err(), "bad second dispatcher must fail");
        self.mat_failed = true;
        wait_until(
          &mut self.sys,
          || self.i0_stopped.load(SeqCst) && self.mat.retained_count() == 0,
          "island 0 rolled back and stopped",
        );
      },
      | Action::PushCrossIslandElement => {
        wait_until(&mut self.sys, || self.i0_pulled.load(SeqCst), "island 0 ready to push");
        self.i0_pulled.store(false, SeqCst);
        let before = self.received.lock().unwrap().len();
        let val = self.next_elem;
        self.next_elem += 1;
        self.callbacks.as_ref().expect("callbacks").0.invoke(Some(val));
        wait_until(&mut self.sys, || self.received.lock().unwrap().len() > before, "cross-island element delivered");
      },
      | Action::StopIsland0 => {
        self.callbacks.as_ref().expect("callbacks").0.invoke(None);
        wait_until(
          &mut self.sys,
          || self.i0_stopped.load(SeqCst) && self.mat.retained_count() == 1,
          "island 0 stopped while island 1 stays retained",
        );
      },
      | Action::FireIsland1Timer => {
        wait_for_timer(&mut self.sys, &self.clock, &self.i1_timer_fired, "island 1 timer fired");
      },
      | Action::StopIsland1 => {
        self.callbacks.as_ref().expect("callbacks").1.invoke(false);
        wait_until(
          &mut self.sys,
          || self.i1_stopped.load(SeqCst) && self.mat.retained_count() == 0,
          "island 1 stopped and released",
        );
      },
    }
    Snapshot { st: self.observe() }
  }
}

fn replay_trace(rows: &[Row<Action, Snapshot>]) -> Option<Mismatch<Action, Snapshot>> {
  let mut harness = MbtHarness::new();
  mismatch(rows, |action| harness.apply(action))
}

#[test]
fn stream_multi_island_materialization_runs_replay() {
  let traces = load::<Action, Snapshot>(include_str!("stream_multi_island_materialization_traces.json"));
  assert_eq!(traces.len(), 3);
  for (name, rows) in traces {
    let err = replay_trace(&rows);
    assert!(err.is_none(), "positive replay failed for {name}: {err:?}");
  }
}

#[test]
fn stream_multi_island_materialization_rejects_broken_modes() {
  let skip_rollback = load::<Action, Snapshot>(include_str!(
    "stream_multi_island_materialization_skip_rollback_on_spawn_failure_traces.json"
  ));
  let m = replay_trace(&skip_rollback["partialSpawnFailureRollsBackTest"])
    .expect("skip_rollback_on_spawn_failure mutant must diverge");
  assert_eq!(m.action, Action::MaterializeGraphFailRollback);
  assert_eq!(m.expected.st.retained_islands, 1);
  assert_eq!(m.actual.st.retained_islands, 0);
  assert!(m.actual.st.i0_stopped && m.actual.st.i0_timers == 0);

  let shared_timers =
    load::<Action, Snapshot>(include_str!("stream_multi_island_materialization_shared_timer_registry_traces.json"));
  let m = replay_trace(&shared_timers["multiIslandTransferAndIsolatedTimersTest"])
    .expect("shared_timer_registry mutant must diverge");
  assert_eq!(m.action, Action::StopIsland0);
  assert_eq!(m.expected.st.i1_timers, 0);
  assert_eq!(m.actual.st.i1_timers, 1);
}

#[test]
fn multi_island_graph_preserves_async_boundaries_and_propagates_completion_and_cancellation() {
  let (mut sys, _sup, mat, _clock, _, _) = setup_system("MultiIslandThreeHops");
  let received = Arc::new(Mutex::new(Vec::new()));
  let src_stopped = Arc::new(AtomicBool::new(false));
  let src_cancelled = Arc::new(AtomicBool::new(false));
  let src_pulled = Arc::new(AtomicBool::new(false));
  let sink_stopped = Arc::new(AtomicBool::new(false));
  let src = TimedSourceStage {
    registry_slot: Arc::new(Mutex::new(None)),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: src_stopped.clone(),
    cancelled: src_cancelled.clone(),
    pulled: src_pulled.clone(),
    schedule_on_create: false,
  };
  let sink = TimedSinkStage {
    registry_slot: Arc::new(Mutex::new(None)),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: sink_stopped.clone(),
    received: received.clone(),
    keep_going: false,
  };
  let mut b = GraphDsl::new();
  let (src_out, src_mat) = b.add_mat(src);
  let ((flow_in, flow_out), _) = GraphFragment::from_stage(DoublingFlow).async_boundary().add_to(&mut b).unwrap();
  let (sink_in, sink_mat) = GraphFragment::from_stage(sink).async_boundary().add_to(&mut b).unwrap();
  b.connect(src_out, flow_in).unwrap();
  b.connect(flow_out, sink_in).unwrap();
  let root = b.combine(src_mat, sink_mat, |s, k| (s, k)).unwrap();
  let closed = b.build(root).unwrap();
  assert_eq!((closed.island_count(), closed.cross_island_edge_count()), (3, 2));

  let (src_cb, _sink_cb) = mat.materialize_graph(&closed).expect("materialize 3-island graph");
  wait_until(
    &mut sys,
    || mat.retained_count() == 3 && src_pulled.load(SeqCst),
    "all 3 island actors retained and pulled",
  );
  for value in [10, 20, 30] {
    src_pulled.store(false, SeqCst);
    src_cb.invoke(Some(value));
    wait_until(&mut sys, || src_pulled.load(SeqCst), "upstream re-pulled across async boundary");
  }
  wait_until(&mut sys, || *received.lock().unwrap() == vec![20, 40, 60], "doubled elements delivered across 3 islands");
  src_cb.invoke(None);
  wait_until(
    &mut sys,
    || src_stopped.load(SeqCst) && sink_stopped.load(SeqCst) && mat.retained_count() == 0,
    "completion propagated across all 3 islands",
  );

  // Verify downstream cancellation propagates upstream across async boundaries.
  src_stopped.store(false, SeqCst);
  src_cancelled.store(false, SeqCst);
  sink_stopped.store(false, SeqCst);
  received.lock().unwrap().clear();
  let (_src_cb2, sink_cb2) = mat.materialize_graph(&closed).expect("re-materialize 3-island graph");
  wait_until(&mut sys, || mat.retained_count() == 3, "3 islands active before cancel");
  sink_cb2.invoke(true);
  wait_until(
    &mut sys,
    || src_cancelled.load(SeqCst) && src_stopped.load(SeqCst) && sink_stopped.load(SeqCst) && mat.retained_count() == 0,
    "downstream cancellation propagated across all 3 islands",
  );
}

#[test]
fn multi_island_graph_resolves_distinct_per_island_dispatchers_and_isolated_timers() {
  let (mut sys, _sup, mat, clock, count_a, count_b) = setup_system("MultiIslandDispatchersTimers");
  let reg_0 = Arc::new(Mutex::new(None));
  let reg_1 = Arc::new(Mutex::new(None));
  let i0_stopped = Arc::new(AtomicBool::new(false));
  let i0_pulled = Arc::new(AtomicBool::new(false));
  let i1_stopped = Arc::new(AtomicBool::new(false));
  let i1_fired = Arc::new(AtomicBool::new(false));
  let received = Arc::new(Mutex::new(Vec::new()));

  let src = TimedSourceStage {
    registry_slot: reg_0.clone(),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: i0_stopped.clone(),
    cancelled: Arc::new(AtomicBool::new(false)),
    pulled: i0_pulled.clone(),
    schedule_on_create: true,
  };
  let sink = TimedSinkStage {
    registry_slot: reg_1.clone(),
    timer_fired: i1_fired.clone(),
    stopped: i1_stopped.clone(),
    received: received.clone(),
    keep_going: true,
  };

  let mut b = GraphDsl::new();
  let (src_out, src_mat) = GraphFragment::from_stage(src)
    .async_boundary()
    .add_attributes(Attributes::dispatcher(DISP_A))
    .add_to(&mut b)
    .unwrap();
  let (sink_in, sink_mat) = GraphFragment::from_stage(sink)
    .async_boundary()
    .add_attributes(Attributes::dispatcher(DISP_B))
    .add_to(&mut b)
    .unwrap();
  b.connect(src_out, sink_in).unwrap();
  let root = b.combine(src_mat, sink_mat, |s, k| (s, k)).unwrap();
  let closed = b.build(root).unwrap();

  let (src_cb, sink_cb) = mat.materialize_graph(&closed).expect("materialize with distinct dispatchers");
  wait_until(&mut sys, || i0_pulled.load(SeqCst), "island 0 pulled across distinct dispatchers");
  src_cb.invoke(Some(11));
  wait_until(&mut sys, || *received.lock().unwrap() == vec![11], "element delivered across distinct dispatchers");
  assert!(count_a.load(SeqCst) > 0, "island 0 must run on DISP_A");
  assert!(count_b.load(SeqCst) > 0, "island 1 must run on DISP_B");
  assert_eq!(reg_0.lock().unwrap().as_ref().unwrap().queued(), 1);
  assert_eq!(reg_1.lock().unwrap().as_ref().unwrap().queued(), 1);

  src_cb.invoke(None);
  wait_until(&mut sys, || i0_stopped.load(SeqCst) && mat.retained_count() == 1, "island 0 stopped");
  assert_eq!(reg_0.lock().unwrap().as_ref().unwrap().queued(), 0, "island 0 timers cleared on stop");
  assert_eq!(reg_1.lock().unwrap().as_ref().unwrap().queued(), 1, "sibling island 1 timers preserved");

  wait_for_timer(&mut sys, &clock, &i1_fired, "sibling island 1 timer fires after island 0 stop");
  sink_cb.invoke(false);
  wait_until(&mut sys, || i1_stopped.load(SeqCst) && mat.retained_count() == 0, "island 1 stopped");
}

#[test]
fn multi_island_partial_spawn_failure_rolls_back_previous_islands_and_timers() {
  let (mut sys, _sup, mat, _clock, count_a, count_b) = setup_system("MultiIslandRollback");
  let reg_0 = Arc::new(Mutex::new(None));
  let reg_2 = Arc::new(Mutex::new(None));
  let i0_stopped = Arc::new(AtomicBool::new(false));
  let i2_stopped = Arc::new(AtomicBool::new(false));

  let src = TimedSourceStage {
    registry_slot: reg_0.clone(),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: i0_stopped.clone(),
    cancelled: Arc::new(AtomicBool::new(false)),
    pulled: Arc::new(AtomicBool::new(false)),
    schedule_on_create: true,
  };
  let sink = TimedSinkStage {
    registry_slot: reg_2.clone(),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: i2_stopped,
    received: Arc::new(Mutex::new(Vec::new())),
    keep_going: true,
  };

  let mut b = GraphDsl::new();
  let (src_out, src_mat) = GraphFragment::from_stage(src)
    .async_boundary()
    .add_attributes(Attributes::dispatcher(DISP_A))
    .add_to(&mut b)
    .unwrap();
  let ((flow_in, flow_out), _) = GraphFragment::from_stage(DoublingFlow)
    .async_boundary()
    .add_attributes(Attributes::dispatcher(DISP_B))
    .add_to(&mut b)
    .unwrap();
  let (sink_in, sink_mat) = GraphFragment::from_stage(sink)
    .async_boundary()
    .add_attributes(Attributes::dispatcher(MISSING_DISP))
    .add_to(&mut b)
    .unwrap();
  b.connect(src_out, flow_in).unwrap();
  b.connect(flow_out, sink_in).unwrap();
  let root = b.combine(src_mat, sink_mat, |s, k| (s, k)).unwrap();
  let closed = b.build(root).unwrap();
  assert_eq!(closed.island_count(), 3);

  assert!(mat.materialize_graph(&closed).is_err(), "island 2 missing dispatcher must fail materialization");
  wait_until(
    &mut sys,
    || i0_stopped.load(SeqCst) && mat.retained_count() == 0,
    "previously spawned islands rolled back and stopped",
  );
  assert!(count_a.load(SeqCst) > 0, "island 0 had been spawned before rollback");
  assert!(count_b.load(SeqCst) > 0, "island 1 had been spawned before rollback");
  assert_eq!(reg_0.lock().unwrap().as_ref().unwrap().queued(), 0, "island 0 timers cleared on rollback");
  assert_eq!(reg_2.lock().unwrap().as_ref().unwrap().queued(), 0, "failed island 2 timers cleared");
}

#[test]
fn single_island_materialize_graph_behavior_and_materialized_value_unchanged() {
  let (mut sys, _sup, mat, _clock, count_a, _) = setup_system("SingleIslandRegression");
  let received = Arc::new(Mutex::new(Vec::new()));
  let src_stopped = Arc::new(AtomicBool::new(false));
  let src_pulled = Arc::new(AtomicBool::new(false));
  let sink_stopped = Arc::new(AtomicBool::new(false));

  let src = TimedSourceStage {
    registry_slot: Arc::new(Mutex::new(None)),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: src_stopped.clone(),
    cancelled: Arc::new(AtomicBool::new(false)),
    pulled: src_pulled.clone(),
    schedule_on_create: false,
  };
  let sink = TimedSinkStage {
    registry_slot: Arc::new(Mutex::new(None)),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: sink_stopped.clone(),
    received: received.clone(),
    keep_going: false,
  };

  let mut b = GraphDsl::new();
  let (src_out, src_mat) = b.add_mat(src);
  let (sink_in, sink_mat) = b.add_mat(sink);
  b.connect(src_out, sink_in).unwrap();
  let root = b.combine(src_mat, sink_mat, |s, _| (s, 42_u32)).unwrap();
  let closed = b.build(root).unwrap().add_attributes(Attributes::from_attribute(DispatcherAttribute::new(DISP_A)));
  assert_eq!(closed.island_count(), 1);

  let (src_cb, tag) = mat.materialize_graph(&closed).expect("single-island materialization");
  assert_eq!(tag, 42_u32);
  wait_until(&mut sys, || src_pulled.load(SeqCst), "single-island initial pull");
  src_cb.invoke(Some(7));
  wait_until(&mut sys, || *received.lock().unwrap() == vec![7], "single-island element delivered");
  src_cb.invoke(None);
  wait_until(&mut sys, || src_stopped.load(SeqCst) && sink_stopped.load(SeqCst), "single-island stages completed");
  assert!(count_a.load(SeqCst) > 0, "single island uses resolved graph dispatcher");
  wait_until(&mut sys, || mat.retained_count() == 0, "single-island retention released");
}

type PausedTasks = Arc<Mutex<Vec<Runnable>>>;

#[derive(Clone, Default)]
struct PausedExecutor(PausedTasks, Arc<Mutex<Option<Arc<StreamMaterializer>>>>);

impl DispatcherExecutor for PausedExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.lock().unwrap().push(task);
    // The supervisor runs on the materializing thread, so this shutdown comes after the island
    // actor was spawned and before the materializer retains it.
    let materializer = self.1.lock().unwrap().take();
    if let Some(materializer) = materializer {
      materializer.shutdown();
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for PausedExecutor {
  fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

#[derive(Clone)]
struct PausedSink {
  registry_slot: Arc<Mutex<Option<StageTimerRegistry>>>,
}

impl InHandler for PausedSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _: i32 = cx.grab(IN0)?;
    Ok(())
  }
}

impl GraphStage for PausedSink {
  type Shape = Inlet<i32>;
  type Mat = ();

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
    _: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, ()), StreamError> {
    let mut logic = StageLogic::new(ins, Vec::new());
    logic.set_in_handler(0, Box::new(self.clone()));
    if let Some(reg) = cx.env().timers().cloned() {
      *self.registry_slot.lock().unwrap() = Some(reg.clone());
      reg.attach(0, Box::new(FlagTimerHandler(Arc::new(AtomicBool::new(false)))));
      reg.stage_timers(0).schedule_once(TIMER_KEY, TIMER_DELAY).expect("the timer is scheduled");
    }
    logic.set_pre_start(|scx| {
      scx.set_keep_going(true);
      Ok(())
    });
    Ok((logic, ()))
  }
}

#[test]
fn failed_island_timers_are_cleared_synchronously_when_hosting_fails_after_actor_start() {
  const PAUSED_DISP: &str = "island-paused-disp";
  let boundary = Arc::new(ChannelBoundary::new());
  let paused = PausedExecutor::default();
  // `/system` starts the supervisor, and the supervisor starts the islands, each in a run of its own
  // (`ActorCell.scala:712-733`). With no pool below them, every such run is on this thread.
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(CountingExecutor::default()), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(CountingExecutor::default()), Throughput::new(5))
    .with_executor(DISP_A, Arc::new(CountingExecutor::default()), Throughput::new(5))
    .with_executor(PAUSED_DISP, Arc::new(paused.clone()), Throughput::new(5));
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(ClockSetup::new(clock.clone()));
  let mut sys = ActorSystem::with_setup("MultiIslandPostSpawnFailure", boundary, setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let mat = Arc::new(StreamMaterializer::defaults().with_supervisor(&sup).with_clock(SharedClock::new(clock)));

  let reg_0 = Arc::new(Mutex::new(None));
  let reg_1 = Arc::new(Mutex::new(None));
  let i0_stopped = Arc::new(AtomicBool::new(false));
  let src = TimedSourceStage {
    registry_slot: reg_0.clone(),
    timer_fired: Arc::new(AtomicBool::new(false)),
    stopped: i0_stopped.clone(),
    cancelled: Arc::new(AtomicBool::new(false)),
    pulled: Arc::new(AtomicBool::new(false)),
    schedule_on_create: true,
  };
  let sink = PausedSink { registry_slot: reg_1.clone() };
  *paused.1.lock().unwrap() = Some(mat.clone());

  let mut b = GraphDsl::new();
  let (src_out, _) = GraphFragment::from_stage(src)
    .async_boundary()
    .add_attributes(Attributes::dispatcher(DISP_A))
    .add_to(&mut b)
    .unwrap();
  let (sink_in, _) = GraphFragment::from_stage(sink)
    .async_boundary()
    .add_attributes(Attributes::dispatcher(PAUSED_DISP))
    .add_to(&mut b)
    .unwrap();
  b.connect(src_out, sink_in).unwrap();
  let closed = b.build_closed().unwrap();

  assert!(mat.materialize_graph(&closed).is_err(), "shutdown after island 1 was spawned must fail materialization");
  assert_eq!(reg_0.lock().unwrap().as_ref().unwrap().queued(), 0, "island 0 timers cleared synchronously");
  assert_eq!(
    reg_1.lock().unwrap().as_ref().unwrap().queued(),
    0,
    "failing island 1 timers cleared synchronously before paused actor drains Shutdown"
  );
  for task in paused.0.lock().unwrap().drain(..) {
    task.run();
  }
  wait_until(&mut sys, || i0_stopped.load(SeqCst) && mat.retained_count() == 0, "island 0 stopped on rollback");
}
