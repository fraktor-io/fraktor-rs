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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/blueprint_reuse_runs_contract.qnt` (#107).

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::{
  async_time::{
    throttle::{ThrottleMode, ThrottleStage},
    ManualClock, SharedClock, StageTimerRegistry,
  },
  kernel::{
    attributes::Attributes,
    error::StreamError,
    flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
    interpreter::{Connection, GraphInterpreter},
    operators::{FlowStage, MapStage},
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    traversal::NotUsed,
  },
};
use serde::Deserialize;
use support::{load, mismatch};

const LIMIT: usize = 10_000;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  ThrottleRun0Emit,
  ThrottleRun1Emit,
  SharedFnRun0,
  SharedFnRun1,
  CreateUnstartedKillSwitch,
  DropUnstartedKillSwitch,
  StartKillSwitch,
  StopKillSwitch,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  run0_done: bool,
  run1_done: bool,
  out0: usize,
  out1: usize,
  fn_calls: usize,
  val0: usize,
  val1: usize,
  unstarted_alive: bool,
  started_alive: bool,
  registered: usize,
  switch_stopped: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Snapshot {
  st: State,
}

/// Resets to 0 on `Clone` so disjoint field captures cannot hide copied user functions.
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

struct SingleElemOut(Option<i32>);

impl OutHandler for SingleElemOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(elem) = self.0.take() {
      cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)?;
    }
    cx.complete(OutletId::new(0));
    Ok(())
  }
}

struct CollectIn(Arc<Mutex<Vec<i32>>>);

impl InHandler for CollectIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    self.0.lock().unwrap().push(elem);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

struct SilentOut;

impl OutHandler for SilentOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Harness {
  shared_throttle: ThrottleStage<i32>,
  shared_map: Arc<dyn FlowStage<Mat = NotUsed>>,
  shared_switch: SharedKillSwitch,
  unstarted_logic: Option<StageLogic>,
  started_interp: Option<GraphInterpreter>,
  state: State,
}

impl Harness {
  fn new() -> Self {
    let shared_throttle =
      ThrottleStage::<i32>::per_element(1, Duration::from_secs(24 * 3600), 1, ThrottleMode::Enforcing)
        .expect("valid throttle");
    let counter = ResetOnCloneCounter::new();
    let shared_map: Arc<dyn FlowStage<Mat = NotUsed>> = Arc::new(MapStage::new(move |_x: i32| counter.next() as i32));
    let shared_switch = KillSwitches::shared("mbt-shared");
    Self {
      shared_throttle,
      shared_map,
      shared_switch,
      unstarted_logic: None,
      started_interp: None,
      state: State::default(),
    }
  }

  fn run_throttle_once(&self, elem: i32) -> usize {
    let clock = Arc::new(ManualClock::new(Duration::from_secs(1)));
    let registry = StageTimerRegistry::new(SharedClock::new(clock));
    let op = self.shared_throttle.build_stage_logic(1, 0, 1, &registry).expect("throttle logic");
    let mut up = StageLogic::new(vec![], vec![0]);
    up.set_out_handler(0, Box::new(SingleElemOut(Some(elem))));
    let collected = Arc::new(Mutex::new(Vec::new()));
    let mut down = StageLogic::new(vec![1], vec![]);
    down.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    down.set_in_handler(0, Box::new(CollectIn(collected.clone())));
    let mut interp = GraphInterpreter::new(
      vec![up, op, down],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interp.init();
    interp.execute(LIMIT);
    let len = collected.lock().unwrap().len();
    len
  }

  fn run_map_once(&self) -> usize {
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let (op, _) = self.shared_map.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
    let mut up = StageLogic::new(vec![], vec![0]);
    up.set_out_handler(0, Box::new(SingleElemOut(Some(0))));
    let collected = Arc::new(Mutex::new(Vec::new()));
    let mut down = StageLogic::new(vec![1], vec![]);
    down.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    down.set_in_handler(0, Box::new(CollectIn(collected.clone())));
    let mut interp = GraphInterpreter::new(
      vec![up, op, down],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interp.init();
    interp.execute(LIMIT);
    let v = collected.lock().unwrap()[0] as usize;
    v
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::ThrottleRun0Emit => {
        let emitted = self.run_throttle_once(1);
        self.state.run0_done = true;
        self.state.out0 = emitted;
      },
      | Action::ThrottleRun1Emit => {
        let emitted = self.run_throttle_once(2);
        self.state.run1_done = true;
        self.state.out1 = emitted;
      },
      | Action::SharedFnRun0 => {
        let v = self.run_map_once();
        self.state.fn_calls += 1;
        self.state.val0 = v;
      },
      | Action::SharedFnRun1 => {
        let v = self.run_map_once();
        self.state.fn_calls += 1;
        self.state.val1 = v;
      },
      | Action::CreateUnstartedKillSwitch => {
        let flow = self.shared_switch.flow::<i32>();
        let env = MaterializationEnv::empty();
        let attrs = Attributes::none();
        let (logic, _) = flow.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
        self.unstarted_logic = Some(logic);
        self.state.unstarted_alive = true;
      },
      | Action::DropUnstartedKillSwitch => {
        drop(self.unstarted_logic.take());
        self.state.unstarted_alive = false;
      },
      | Action::StartKillSwitch => {
        let flow = self.shared_switch.flow::<i32>();
        let env = MaterializationEnv::empty();
        let attrs = Attributes::none();
        let (op, _) = flow.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
        let mut up = StageLogic::new(vec![], vec![0]);
        up.set_out_handler(0, Box::new(SilentOut));
        let mut down = StageLogic::new(vec![1], vec![]);
        down.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
        let mut interp = GraphInterpreter::new(
          vec![up, op, down],
          vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
        );
        interp.init();
        interp.execute(LIMIT);
        self.started_interp = Some(interp);
        self.state.started_alive = true;
      },
      | Action::StopKillSwitch => {
        self.shared_switch.shutdown();
        if let Some(mut interp) = self.started_interp.take() {
          interp.run_async_inputs(usize::MAX, LIMIT);
          assert!(interp.is_completed());
        }
        self.state.started_alive = false;
        self.state.switch_stopped = true;
      },
    }
    self.state.registered = self.shared_switch.termination_signal().listener_count();
    Snapshot { st: self.state.clone() }
  }
}

#[test]
fn blueprint_reuse_runs_replay() {
  for (run, rows) in load::<Action, Snapshot>(include_str!("blueprint_reuse_runs_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn blueprint_reuse_runs_rejects_broken_modes() {
  let traces = load::<Action, Snapshot>(include_str!("blueprint_reuse_runs_shared_logic_state_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["twoThrottleRunsIndependentTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.st.out1, diff.expected.st.out1), (2, Action::ThrottleRun1Emit, 1, 0));

  let traces = load::<Action, Snapshot>(include_str!("blueprint_reuse_runs_copied_user_fn_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["sharedUserFnCountsAcrossRunsTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.st.val1, diff.expected.st.val1), (2, Action::SharedFnRun1, 2, 1));

  let traces = load::<Action, Snapshot>(include_str!("blueprint_reuse_runs_registered_at_creation_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["sharedKillSwitchUnstartedAndStartedTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.registered, diff.expected.st.registered),
    (1, Action::CreateUnstartedKillSwitch, 0, 1)
  );
}
