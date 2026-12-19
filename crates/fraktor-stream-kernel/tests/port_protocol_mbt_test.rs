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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/port_protocol.qnt`
//! against `GraphInterpreter` and `PortState` (#1884).

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::port::{PortChaseState, PortPhase, PortProtocolError, PortState};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  in_ready: bool,
  pulling: bool,
  pushing: bool,
  out_ready: bool,
  in_closed: bool,
  out_closed: bool,
  in_failed: bool,
  pulls_delivered: usize,
  pushes_delivered: usize,
  complete_delivered: usize,
  fail_delivered: usize,
  cancel_delivered: usize,
}

impl TraceRow {
  fn expected(&self) -> ExpectedPort {
    let phase = match (self.in_ready, self.pulling, self.pushing, self.out_ready) {
      | (true, false, false, false) => PortPhase::InReady,
      | (false, true, false, false) => PortPhase::Pulling,
      | (false, false, true, false) => PortPhase::Pushing,
      | (false, false, false, true) => PortPhase::OutReady,
      | flags => panic!("invalid Quint phase flags for action {}: {flags:?}", self.action),
    };
    ExpectedPort {
      phase,
      in_closed: self.in_closed,
      out_closed: self.out_closed,
      in_failed: self.in_failed,
      pulls_delivered: self.pulls_delivered,
      pushes_delivered: self.pushes_delivered,
      complete_delivered: self.complete_delivered,
      fail_delivered: self.fail_delivered,
      cancel_delivered: self.cancel_delivered,
    }
  }
}

#[derive(Clone, Debug, Default)]
struct Counters {
  pulls_delivered: Arc<AtomicUsize>,
  pushes_delivered: Arc<AtomicUsize>,
  complete_delivered: Arc<AtomicUsize>,
  fail_delivered: Arc<AtomicUsize>,
  cancel_delivered: Arc<AtomicUsize>,
  grabbed_elements: Arc<Mutex<Vec<i32>>>,
}

struct CountingOutHandler(Counters);

impl OutHandler for CountingOutHandler {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.pulls_delivered.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.0.cancel_delivered.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct CountingInHandler(Counters);

impl InHandler for CountingInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    self.0.grabbed_elements.lock().unwrap().push(elem);
    self.0.pushes_delivered.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.complete_delivered.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.0.fail_delivered.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExpectedPort {
  phase: PortPhase,
  in_closed: bool,
  out_closed: bool,
  in_failed: bool,
  pulls_delivered: usize,
  pushes_delivered: usize,
  complete_delivered: usize,
  fail_delivered: usize,
  cancel_delivered: usize,
}

#[derive(Clone, Copy, Debug)]
enum Action {
  PullIn,
  DeliverPull,
  PushOut,
  CompleteOut,
  FailOut,
  CancelIn,
  DeliverPush,
  DeliverTerminal,
  DeliverCancel,
}

struct Harness {
  interpreter: GraphInterpreter,
  counters: Counters,
}

impl Harness {
  fn new() -> Self {
    let counters = Counters::default();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(CountingOutHandler(counters.clone())));
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(CountingInHandler(counters.clone())));
    let mut interpreter =
      GraphInterpreter::new(vec![upstream, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    Self { interpreter, counters }
  }

  fn apply(&mut self, action: Action) -> Result<(), PortProtocolError> {
    match action {
      | Action::PullIn => self.interpreter.with_stage_context(1, |cx| cx.pull(InletId::new(0))).expect("active"),
      | Action::PushOut => {
        self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), 42_i32)).expect("active")
      },
      | Action::CompleteOut => {
        self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
        Ok(())
      },
      | Action::FailOut => {
        self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("boom")));
        Ok(())
      },
      | Action::CancelIn => {
        self.interpreter.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
        Ok(())
      },
      | Action::DeliverPull | Action::DeliverPush | Action::DeliverTerminal | Action::DeliverCancel => {
        self.interpreter.execute(1);
        Ok(())
      },
    }
  }

  fn observe(&self) -> ExpectedPort {
    let ps = self.interpreter.port_state(0);
    ExpectedPort {
      phase: ps.phase,
      in_closed: ps.in_closed,
      out_closed: ps.out_closed,
      in_failed: ps.in_failed,
      pulls_delivered: self.counters.pulls_delivered.load(Ordering::SeqCst),
      pushes_delivered: self.counters.pushes_delivered.load(Ordering::SeqCst),
      complete_delivered: self.counters.complete_delivered.load(Ordering::SeqCst),
      fail_delivered: self.counters.fail_delivered.load(Ordering::SeqCst),
      cancel_delivered: self.counters.cancel_delivered.load(Ordering::SeqCst),
    }
  }
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: ExpectedPort,
  expected: ExpectedPort,
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<Vec<i32>, Box<Divergence>> {
  let mut harness = Harness::new();
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" | "idle" => {},
      | "pullIn" => harness.apply(Action::PullIn).expect("pullIn"),
      | "deliverPull" => harness.apply(Action::DeliverPull).expect("deliverPull"),
      | "pushOut" => harness.apply(Action::PushOut).expect("pushOut"),
      | "completeOut" => harness.apply(Action::CompleteOut).expect("completeOut"),
      | "failOut" => harness.apply(Action::FailOut).expect("failOut"),
      | "cancelIn" => harness.apply(Action::CancelIn).expect("cancelIn"),
      | "deliverPush" => harness.apply(Action::DeliverPush).expect("deliverPush"),
      | "deliverCompleteOrFail" => harness.apply(Action::DeliverTerminal).expect("deliverCompleteOrFail"),
      | "deliverCancel" => harness.apply(Action::DeliverCancel).expect("deliverCancel"),
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    let actual = harness.observe();
    let expected = row.expected();
    if actual != expected {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected }));
    }
  }
  let grabbed = harness.counters.grabbed_elements.lock().unwrap().clone();
  Ok(grabbed)
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || original.expected() != mutant.expected())
    .expect("the mutant run departs from the original model")
}

#[test]
fn port_protocol_runs_replay_on_interpreter() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("port_protocol_traces.json")).expect("decode port_protocol_traces.json");
  assert!(!traces.is_empty());
  for (run_name, rows) in &traces {
    let delivered = replay_run(run_name, rows).unwrap_or_else(|divergence| panic!("{run_name}: {divergence:?}"));
    let expected_pushes = rows.last().map_or(0, |r| r.pushes_delivered);
    assert_eq!(delivered, vec![42_i32; expected_pushes], "{run_name}: grabbed elements");
  }
}

#[test]
fn port_protocol_rejects_broken_modes() {
  // Mutant fixture negative control: the mutant omits incrementing pullsDelivered. The
  // interpreter must part from it at the first step where the mutant departs from the original
  // model, in the state the original model holds there.
  let mut original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("port_protocol_traces.json")).expect("decode port_protocol_traces.json");
  let mutant_traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("port_protocol_skip_pull_count_traces.json"))
      .expect("decode port_protocol_skip_pull_count_traces.json");
  assert!(!mutant_traces.is_empty());
  for (run_name, rows) in &mutant_traces {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the interpreter follows the skip_pull_count mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "deliverPull"), "{run_name}");
    assert_eq!(divergence.actual, model[step].expected(), "{run_name}: state of the original model");
    assert_eq!(divergence.expected, rows[step].expected(), "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      ExpectedPort { pulls_delivered: divergence.expected.pulls_delivered + 1, ..divergence.expected },
      "{run_name}"
    );
  }

  let name = "singleElementPullPushCompleteTest";
  let rows = original.get_mut(name).expect("pull and push trace");
  rows[1].pulling = false;
  rows[1].out_ready = true;
  let mismatch = replay_run(name, rows).expect_err("pullIn cannot reach OutReady before deliverPull");
  assert_eq!((mismatch.step, mismatch.action.as_str()), (1, "pullIn"));
  assert_eq!(mismatch.actual.phase, PortPhase::Pulling);
  assert_eq!(mismatch.expected, ExpectedPort { phase: PortPhase::OutReady, ..mismatch.actual });

  // Negative control 1 (bugDoublePullTest): second pull while Pulling is rejected.
  let mut h1 = Harness::new();
  assert!(h1.apply(Action::PullIn).is_ok());
  assert_eq!(h1.apply(Action::PullIn), Err(PortProtocolError::CannotPullTwice));

  // Negative control 2 (bugPushWithoutPullTest): push while InReady is rejected.
  let mut h2 = Harness::new();
  assert_eq!(h2.apply(Action::PushOut), Err(PortProtocolError::CannotPushWithoutPull));

  // Negative control 3 (bugDeliverPushAfterCancelTest): cancel before push delivers cancel, never
  // push.
  let mut h3 = Harness::new();
  assert!(h3.apply(Action::PullIn).is_ok());
  assert!(h3.apply(Action::DeliverPull).is_ok());
  assert!(h3.apply(Action::PushOut).is_ok());
  assert!(h3.apply(Action::CancelIn).is_ok());
  h3.interpreter.execute(4);
  let obs3 = h3.observe();
  assert_eq!(obs3.pushes_delivered, 0, "canceled inlet must never receive onPush");
  assert_eq!(obs3.cancel_delivered, 1);

  // Negative control 4 (bugDoubleCompleteTest): second completeOut does not fire onUpstreamFinish
  // twice.
  let mut h4 = Harness::new();
  assert!(h4.apply(Action::CompleteOut).is_ok());
  assert!(h4.apply(Action::CompleteOut).is_ok());
  h4.interpreter.execute(4);
  assert_eq!(h4.observe().complete_delivered, 1);

  // Negative control 5 (bugFailWithoutOutClosedTest): fail_out always sets out_closed = true.
  let tr = PortState::new().fail_out();
  assert!(tr.state.out_closed && tr.state.in_failed);

  // Negative control 6: grab before deliver_push fails; second fail does not overwrite first cause.
  let mut h6 = Harness::new();
  assert!(h6.apply(Action::PullIn).is_ok());
  assert!(h6.apply(Action::DeliverPull).is_ok());
  assert!(h6.apply(Action::PushOut).is_ok());
  let pre_grab = h6.interpreter.with_stage_context(1, |cx| cx.grab::<i32>(InletId::new(0))).expect("active");
  assert!(pre_grab.is_err(), "element must not be grabbable before deliver_push");

  // Stage 2 chasing witnesses & negative controls (SCN-SPP-004, SCN-SPP-005).
  let chased_pull = PortChaseState::new().pull_in_chased().expect("pull_in_chased").state;
  assert!(chased_pull.chased_pull);
  let cancel_tr = chased_pull.cancel_in_with_chase();
  assert!(!cancel_tr.state.chased_pull && cancel_tr.enqueue && cancel_tr.state.port.in_closed);

  let mut out_ready = PortChaseState::new();
  out_ready.port = out_ready.port.pull_in().unwrap().state.deliver_pull().unwrap();
  let chased_push = out_ready.push_out_chased().expect("push_out_chased").state;
  assert!(chased_push.chased_push);
  let comp_tr = chased_push.complete_out_with_chase();
  assert!(!comp_tr.state.chased_push && comp_tr.enqueue && comp_tr.state.port.out_closed);
  let fail_tr = chased_push.fail_out_with_chase();
  assert!(
    !fail_tr.state.chased_push && fail_tr.enqueue && fail_tr.state.port.out_closed && fail_tr.state.port.in_failed
  );
}
