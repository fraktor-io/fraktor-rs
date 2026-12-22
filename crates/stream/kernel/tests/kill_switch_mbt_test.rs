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

//! Replays `kill_switch.qnt` on two flows materialized from one `SharedKillSwitch`.
//!
//! Each flow is `source -> switch.flow -> sink` on its own `GraphInterpreter`. The replay
//! observes the switch's signal and listeners, the async input queued on each flow's
//! interpreter (only the switch stage has a callback), and what each source and sink saw. A flow
//! the switch completed cancelled its upstream; a flow that finished normally did not.
//!
//! The synchronous API returns after the lock and callback scopes end. For the split
//! Quint steps, a successful signal transition opens the model's lock interval and a
//! delivered input opens its callback interval. The matching end actions close them.
//! These flags check the trace protocol. Runtime lock ownership is internal.

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch, Mismatch};
}

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::termination_signal::{SignalKind, TerminationState};
use serde::Deserialize;
use support::{load, mismatch, Mismatch};

const LIMIT: usize = 1_000;
const SOURCE: usize = 0;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  Materialize0,
  Materialize1,
  CreateUnstarted0,
  DropUnstarted0,
  StartUnstarted0,
  PassElement,
  TriggerShutdown,
  TriggerAbort,
  ReleaseLock,
  Deliver0,
  Deliver1,
  ExitCallback,
  IgnoredSignal,
  FinishNormally0,
  FinishNormally1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Snapshot {
  st: State,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  signal: u8,
  queried_signal: u8,
  signal_sets: usize,
  ignored_signals: usize,
  f0: u8,
  f1: u8,
  reg0: bool,
  reg1: bool,
  lock_held: bool,
  in_callback: bool,
  pend0: bool,
  pend1: bool,
  term0: usize,
  term1: usize,
  passed: usize,
}

#[derive(Default)]
struct Seen {
  cancelled: bool,
  received: usize,
  completed: usize,
  failed: usize,
}

type Shared = Arc<Mutex<Seen>>;

struct Source(Shared);

impl OutHandler for Source {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().cancelled = true;
    cx.cancel_stage(cause);
    Ok(())
  }
}

struct Sink(Shared);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _element: i32 = cx.grab(InletId::new(0))?;
    self.0.lock().unwrap().received += 1;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed += 1;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failed += 1;
    cx.fail_stage(error);
    Ok(())
  }
}

struct Materialized {
  interpreter: GraphInterpreter,
  seen: Shared,
}

impl Materialized {
  fn new(switch: &SharedKillSwitch) -> Self {
    let flow: Box<dyn FlowStage<Mat = SharedKillSwitch>> = Box::new(switch.flow::<i32>());
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    let (logic, _) = flow.create_logic_and_materialized_value(0, 1, &cx).expect("kill switch logic");
    Self::from_logic(logic)
  }

  fn from_logic(logic: StageLogic) -> Self {
    let seen = Shared::default();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Source(seen.clone())));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Sink(seen.clone())));
    sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    let mut interpreter = GraphInterpreter::new(
      vec![source, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, seen }
  }

  fn upstream(&mut self, action: impl FnOnce(&mut StageContext<'_>)) {
    self.interpreter.with_stage_context(SOURCE, action);
    self.interpreter.execute(LIMIT);
  }

  fn phase(&self) -> u8 {
    let seen = self.seen.lock().unwrap();
    match (seen.failed, seen.completed, seen.cancelled) {
      | (1.., ..) => 3,
      | (0, 1.., true) => 2,
      | (0, 1.., false) => 4,
      | _ => 1,
    }
  }
}

struct Harness {
  switch: SharedKillSwitch,
  flows: [Option<Materialized>; 2],
  unstarted0: Option<StageLogic>,
  registered: [bool; 2],
  lock_held: bool,
  in_callback: bool,
  signal_sets: usize,
  ignored_signals: usize,
}

impl Harness {
  fn new() -> Self {
    Self {
      switch: KillSwitches::shared("switch"),
      flows: [None, None],
      unstarted0: None,
      registered: [false; 2],
      lock_held: false,
      in_callback: false,
      signal_sets: 0,
      ignored_signals: 0,
    }
  }

  fn flow(&mut self, index: usize) -> &mut Materialized {
    self.flows[index].as_mut().expect("the flow is materialized")
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    let listeners = self.switch.termination_signal().listener_count();
    let before = self.switch.termination_signal().state();
    match action {
      | Action::Init => *self = Self::new(),
      | Action::Materialize0 => self.flows[0] = Some(Materialized::new(&self.switch)),
      | Action::Materialize1 => self.flows[1] = Some(Materialized::new(&self.switch)),
      | Action::CreateUnstarted0 => {
        let flow = self.switch.flow::<i32>();
        let env = MaterializationEnv::empty();
        let attrs = Attributes::none();
        let cx = CreateContext::new(&attrs, &env);
        let (logic, _) = flow.create_logic_and_materialized_value(0, 1, &cx).expect("kill switch logic");
        self.unstarted0 = Some(logic);
      },
      | Action::DropUnstarted0 => drop(self.unstarted0.take().expect("stage logic has been created")),
      | Action::StartUnstarted0 => {
        let logic = self.unstarted0.take().expect("stage logic has been created");
        self.flows[0] = Some(Materialized::from_logic(logic));
      },
      | Action::PassElement => {
        let running = (0..2).find(|&index| self.flows[index].as_ref().is_some_and(|flow| flow.phase() == 1));
        let flow = self.flow(running.expect("a flow is running"));
        flow.upstream(|cx| cx.push(OutletId::new(0), 1_i32).expect("the source has demand"));
      },
      | Action::TriggerShutdown => self.switch.shutdown(),
      | Action::TriggerAbort => self.switch.abort(StreamError::from_message("Abort")),
      | Action::IgnoredSignal => match before {
        | TerminationState::Signaled(SignalKind::Shutdown) => self.switch.abort(StreamError::from_message("late")),
        | _ => self.switch.shutdown(),
      },
      | Action::ReleaseLock => self.lock_held = false,
      | Action::ExitCallback => self.in_callback = false,
      | Action::Deliver0 | Action::Deliver1 => {
        let index = usize::from(action == Action::Deliver1);
        self.in_callback = self.flow(index).interpreter.run_async_inputs(usize::MAX, LIMIT) == 1;
      },
      | Action::FinishNormally0 => self.flow(0).upstream(|cx| cx.complete(OutletId::new(0))),
      | Action::FinishNormally1 => self.flow(1).upstream(|cx| cx.complete(OutletId::new(0))),
    }
    let after = self.switch.termination_signal().state();
    if before == TerminationState::Open && after != TerminationState::Open {
      self.signal_sets += 1;
      self.lock_held = true;
      self.registered = [false; 2];
    } else {
      // Only the flow touched by this action can add or remove a listener.
      let count = self.switch.termination_signal().listener_count();
      if count != listeners {
        let index = usize::from(matches!(action, Action::Materialize1 | Action::FinishNormally1));
        self.registered[index] = count > listeners;
      }
    }
    if action == Action::IgnoredSignal && before != TerminationState::Open && after == before {
      self.ignored_signals += 1;
    }
    assert_eq!(
      self.switch.termination_signal().listener_count(),
      self.registered.iter().filter(|&&registered| registered).count(),
      "{action:?} listener count"
    );
    self.observe()
  }

  fn observe(&self) -> Snapshot {
    let signal = self.switch.termination_signal();
    let phase = |index: usize| self.flows[index].as_ref().map_or(0, Materialized::phase);
    let pending =
      |index: usize| self.flows[index].as_ref().is_some_and(|flow| !flow.interpreter.async_inputs().is_empty());
    let seen =
      |index: usize, f: fn(&Seen) -> usize| self.flows[index].as_ref().map_or(0, |flow| f(&flow.seen.lock().unwrap()));
    let state = signal.state();
    let queried_signal = match state.signal() {
      | None => 0,
      | Some(SignalKind::Shutdown) => 1,
      | Some(SignalKind::Abort) => 2,
    };
    Snapshot {
      st: State {
        signal: match state {
          | TerminationState::Open => 0,
          | TerminationState::Signaled(SignalKind::Shutdown) => 1,
          | TerminationState::Signaled(SignalKind::Abort) => 2,
        },
        queried_signal,
        signal_sets: self.signal_sets,
        ignored_signals: self.ignored_signals,
        f0: if self.unstarted0.is_some() { 5 } else { phase(0) },
        f1: phase(1),
        reg0: self.registered[0],
        reg1: self.registered[1],
        lock_held: self.lock_held,
        in_callback: self.in_callback,
        pend0: pending(0),
        pend1: pending(1),
        term0: seen(0, |seen| seen.completed + seen.failed),
        term1: seen(1, |seen| seen.completed + seen.failed),
        passed: seen(0, |seen| seen.received) + seen(1, |seen| seen.received),
      },
    }
  }
}

#[test]
fn kill_switch_runs_replay_on_interpreter() {
  let diverged: Vec<(String, Mismatch<Action, Snapshot>)> = load(include_str!("kill_switch_traces.json"))
    .into_iter()
    .filter_map(|(run, rows)| {
      let mut harness = Harness::new();
      mismatch(&rows, |action| harness.apply(action)).map(|diff| (run, diff))
    })
    .collect();
  assert_eq!(diverged, Vec::new());
}

type Divergence = (usize, Action, State, State);

fn first_divergence(fixture: &str, run: &str) -> Divergence {
  let traces = load::<Action, Snapshot>(fixture);
  let mut harness = Harness::new();
  let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("the broken mode must diverge");
  (diff.step, diff.action, diff.actual.st, diff.expected.st)
}

#[test]
fn kill_switch_rejects_broken_modes() {
  let (step, action, actual, expected) =
    first_divergence(include_str!("kill_switch_overwrite_signal_traces.json"), "uniqueShutdownCompletesFlowTest");
  assert_eq!((step, action, actual.signal, actual.queried_signal), (7, Action::IgnoredSignal, 1, 1));
  assert_eq!(expected, State { signal: 2, queried_signal: 2, ..actual });

  let (step, action, actual, expected) =
    first_divergence(include_str!("kill_switch_wrong_signal_query_traces.json"), "uniqueShutdownCompletesFlowTest");
  assert_eq!((step, action, actual.signal, actual.queried_signal), (3, Action::TriggerShutdown, 1, 1));
  assert_eq!(expected, State { queried_signal: 0, ..actual });

  let (step, action, actual, expected) = first_divergence(
    include_str!("kill_switch_late_materialize_runs_traces.json"),
    "lateMaterializationTerminatesImmediatelyTest",
  );
  assert_eq!((step, action, actual.f0, actual.reg0), (3, Action::Materialize0, 3, false));
  assert_eq!(expected, State { f0: 1, reg0: true, term0: 0, ..actual });

  let (step, action, actual, expected) =
    first_divergence(include_str!("kill_switch_abort_completes_traces.json"), "uniqueAbortFailsFlowTest");
  assert_eq!((step, action, actual.f0), (4, Action::Deliver0, 3));
  assert_eq!(expected, State { f0: 2, ..actual });

  let (step, action, actual, expected) =
    first_divergence(include_str!("kill_switch_snapshot_misses_listener_traces.json"), "finishedFlowIgnoresSignalTest");
  assert_eq!((step, action, actual.pend1), (4, Action::TriggerShutdown, true));
  assert_eq!(expected, State { pend1: false, ..actual });

  let (step, action, actual, expected) = first_divergence(
    include_str!("kill_switch_keep_dropped_notification_traces.json"),
    "queuedNotificationDroppedOnStopTest",
  );
  assert_eq!((step, action, actual.pend0), (4, Action::FinishNormally0, false));
  assert_eq!(expected, State { pend0: true, ..actual });

  let (step, action, actual, expected) = first_divergence(
    include_str!("kill_switch_keep_unstarted_listener_traces.json"),
    "unstartedFlowUnregistersOnDropTest",
  );
  assert_eq!((step, action, actual.signal, actual.reg0), (1, Action::CreateUnstarted0, 0, false));
  assert_eq!(expected, State { reg0: true, ..actual });

  let (step, action, actual, expected) = first_divergence(
    include_str!("kill_switch_start_unstarted_ignores_signal_traces.json"),
    "unstartedFlowStartedAfterShutdownTerminatesTest",
  );
  assert_eq!((step, action, actual.f0, actual.reg0), (4, Action::StartUnstarted0, 2, false));
  assert_eq!(expected, State { f0: 1, reg0: true, term0: 0, ..actual });
}
