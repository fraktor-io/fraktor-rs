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

//! Real-runtime 1:1 MBT replay for `crates/stream/kernel/specs/interface/monitor_watch_termination_contract.qnt`.
//!
//! The stream is `upstream -> WatchTerminationFlow -> MonitorFlow -> downstream` on one
//! `GraphInterpreter`. The interpreter runs a stage's `postStop` in the same event as its terminal
//! signal, so the spec's separate `postStop` step checks that nothing changed after it ran.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Wake, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, AbruptTerminationError, StreamError},
  flow_control::monitor::{FlowMonitor, FlowMonitorState, MonitorFlow, WatchTerminationFlow, WatchTerminationFuture},
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;

const UPSTREAM: usize = 0;
const WATCH: usize = 1;
const MONITOR: usize = 2;
const DOWNSTREAM: usize = 3;
const OUT: OutletId = OutletId::new(0);
const IN: InletId = InletId::new(0);
const UPSTREAM_FAILURE: &str = "upstream boom";
const CANCEL_CAUSE: &str = "downstream boom";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  phase: u8,
  stopped: bool,
  monitor: u8,
  watch: u8,
  watch_sets: u32,
  elems: u32,
  in_callback: bool,
  callback_runs: u32,
}

impl ModelState {
  /// The interpreter stops a stage within the event that delivers its terminal signal, so the
  /// model's `stopped` holds from that step on (phases 1-4); phase 5 already sets it.
  fn comparable(mut self) -> Self {
    self.stopped |= (1..=4).contains(&self.phase);
    self
  }

  fn fields(&self) -> [(&'static str, String); 8] {
    [
      ("phase", self.phase.to_string()),
      ("stopped", self.stopped.to_string()),
      ("monitor", self.monitor.to_string()),
      ("watch", self.watch.to_string()),
      ("watchSets", self.watch_sets.to_string()),
      ("elems", self.elems.to_string()),
      ("inCallback", self.in_callback.to_string()),
      ("callbackRuns", self.callback_runs.to_string()),
    ]
  }
}

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  st: ModelState,
}

type TraceMap = BTreeMap<String, Vec<TraceRow>>;

/// `(run, step, action, field, trace value, runtime value)` of a pinned first divergence.
type Pinned = (&'static str, usize, &'static str, &'static str, &'static str, &'static str);

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

#[derive(Default)]
struct PortLog {
  received: Vec<u32>,
  completed: bool,
  failure: Option<StreamError>,
  cancel_cause: Option<Option<StreamError>>,
}

type SharedLog = Arc<Mutex<PortLog>>;

struct Upstream(SharedLog);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().expect("log").cancel_cause = Some(cause.clone());
    cx.cancel_stage(cause);
    Ok(())
  }
}

struct Downstream(SharedLog);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<u32>(IN)?;
    self.0.lock().expect("log").received.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("log").completed = true;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("log").failure = Some(error.clone());
    cx.fail_stage(error);
    Ok(())
  }
}

/// The task awaiting the termination future; every wake records what the future held then.
struct CallbackTask {
  future: WatchTerminationFuture,
  wakes: Mutex<Vec<Option<Result<(), StreamError>>>>,
}

impl Wake for CallbackTask {
  fn wake(self: Arc<Self>) {
    let seen = self.future.value();
    self.wakes.lock().expect("wakes").push(seen);
  }
}

fn error_text(error: &StreamError) -> String {
  if error.downcast_ref::<AbruptStageTerminationError>().is_some() {
    String::from("abrupt")
  } else {
    format!("{error}")
  }
}

fn outcome_text(outcome: Option<&Result<(), StreamError>>) -> String {
  match outcome {
    | None => String::from("pending"),
    | Some(Ok(())) => String::from("done"),
    | Some(Err(error)) => error_text(error),
  }
}

struct ReplayHarness {
  graph: GraphInterpreter,
  log: SharedLog,
  monitor: FlowMonitor<u32>,
  watch: WatchTerminationFuture,
  task: Arc<CallbackTask>,
  pushed: u32,
  callback_runs: u32,
  in_callback: bool,
}

impl ReplayHarness {
  fn new() -> Self {
    let attrs = Attributes::default();
    let env = MaterializationEnv::empty();
    let create = CreateContext::new(&attrs, &env);
    let (watch_logic, watch) =
      WatchTerminationFlow::<u32>::new().create_logic_and_materialized_value(0, 1, &create).expect("watch");
    let (monitor_logic, monitor) =
      MonitorFlow::<u32>::new().create_logic_and_materialized_value(1, 2, &create).expect("monitor");
    let log = SharedLog::default();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream(log.clone())));
    let mut downstream = StageLogic::new(vec![2], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(log.clone())));
    let mut graph = GraphInterpreter::new(
      vec![upstream, watch_logic, monitor_logic, downstream],
      vec![
        Connection::new(Some((UPSTREAM, 0)), Some((WATCH, 0))),
        Connection::new(Some((WATCH, 0)), Some((MONITOR, 0))),
        Connection::new(Some((MONITOR, 0)), Some((DOWNSTREAM, 0))),
      ],
    );
    graph.init();
    graph.execute(16);
    let task = Arc::new(CallbackTask { future: watch.clone(), wakes: Mutex::default() });
    let mut pending = watch.clone();
    let polled = Pin::new(&mut pending).poll(&mut Context::from_waker(&Waker::from(task.clone())));
    assert!(polled.is_pending(), "the termination future resolved before the stream ran");
    Self { graph, log, monitor, watch, task, pushed: 0, callback_runs: 0, in_callback: false }
  }

  fn drive(&mut self, stage: usize, signal: impl FnOnce(&mut StageContext<'_>)) -> Result<(), String> {
    self.graph.with_stage_context(stage, signal).ok_or_else(|| format!("stage {stage} already stopped"))?;
    self.graph.execute(32);
    Ok(())
  }

  fn receive(&mut self) -> Result<(), String> {
    self.drive(DOWNSTREAM, |cx| cx.pull(IN).expect("downstream pull"))?;
    self.pushed += 1;
    let element = self.pushed;
    self.drive(UPSTREAM, |cx| cx.push(OUT, element).expect("upstream push"))
  }

  /// Runs the woken task once; the future must already hold its result when the task polls it.
  fn invoke_callback(&mut self) -> Result<(), String> {
    let wakes = self.task.wakes.lock().expect("wakes").clone();
    let Some(seen) = wakes.first() else {
      return Ok(());
    };
    if seen.is_none() {
      return Err(String::from("the task was woken before the termination future held its result"));
    }
    let waker = Waker::from(self.task.clone());
    match Pin::new(&mut self.watch).poll(&mut Context::from_waker(&waker)) {
      | Poll::Ready(result) if outcome_text(Some(&result)) == outcome_text(seen.as_ref()) => {
        self.callback_runs += 1;
        self.in_callback = true;
        Ok(())
      },
      | Poll::Ready(result) => Err(format!("the result changed after the wake: {}", outcome_text(Some(&result)))),
      | Poll::Pending => Err(String::from("the woken task found the termination future pending")),
    }
  }

  fn step(&mut self, action: &str) -> Result<(), String> {
    match action {
      | "init" | "idle" | "postStop" | "bugPostStopOverwritesMonitor" | "bugPostStopRecompletesWatch" => Ok(()),
      | "receive" | "bugReceiveKeepsInitialized" => self.receive(),
      | "upstreamFinish" | "bugFinishFailsWatch" => self.drive(UPSTREAM, |cx| cx.complete(OUT)),
      | "upstreamFail" | "bugFailureReportsFinished" => {
        self.drive(UPSTREAM, |cx| cx.fail(OUT, StreamError::from_message(UPSTREAM_FAILURE)))
      },
      | "downstreamCancel" => self.drive(DOWNSTREAM, |cx| cx.cancel(IN, None)),
      | "downstreamCancelWithCause" | "bugCancelCauseCompletesSuccess" => {
        self.drive(DOWNSTREAM, |cx| cx.cancel(IN, Some(StreamError::from_message(CANCEL_CAUSE))))
      },
      | "abruptTermination" | "bugAbruptLeavesWatchPending" => {
        self.graph.try_abort(StreamError::from_error(AbruptTerminationError::new("materializer shutdown")));
        Ok(())
      },
      | "invokeWatchCallback" | "bugNotifyBeforeComplete" => self.invoke_callback(),
      | "exitWatchCallback" => {
        self.in_callback = false;
        Ok(())
      },
      | other => Err(format!("unsupported action: {other}")),
    }
  }

  /// Reads the phase from the signals the outer stages saw, and checks every recorded cause.
  fn phase(&self) -> Result<u8, String> {
    let log = self.log.lock().expect("log");
    let stopped = self.graph.stage(WATCH).is_finalized() && self.graph.stage(MONITOR).is_finalized();
    let phase = match (&log.failure, &log.cancel_cause) {
      | (Some(error), _) => {
        if error_text(error) != UPSTREAM_FAILURE {
          return Err(format!("downstream saw failure `{}`", error_text(error)));
        }
        4
      },
      | (None, Some(None)) => 2,
      | (None, Some(Some(cause))) if error_text(cause) == CANCEL_CAUSE => 3,
      | (None, Some(Some(cause))) => return Err(format!("upstream saw cancel cause `{}`", error_text(cause))),
      | (None, None) if log.completed => 1,
      | (None, None) if stopped => 5,
      | (None, None) => 0,
    };
    let expected_cause = match phase {
      | 3 => Some(CANCEL_CAUSE),
      | 4 => Some(UPSTREAM_FAILURE),
      | 5 => Some("abrupt"),
      | _ => None,
    };
    if let (Some(cause), Some(Err(error))) = (expected_cause, self.watch.value()) {
      if error_text(&error) != cause {
        return Err(format!("phase {phase}: the termination future failed with `{}`", error_text(&error)));
      }
    }
    Ok(phase)
  }

  fn monitor_code(&self, phase: u8) -> Result<u8, String> {
    let last = self.log.lock().expect("log").received.last().copied();
    match self.monitor.state() {
      | FlowMonitorState::Initialized => Ok(0),
      | FlowMonitorState::Received(element) if Some(element) == last => Ok(1),
      | FlowMonitorState::Received(element) => Err(format!("monitor holds {element}, downstream last saw {last:?}")),
      | FlowMonitorState::Finished => Ok(2),
      | FlowMonitorState::Failed(error) => match (phase, error_text(&error).as_str()) {
        | (4, UPSTREAM_FAILURE) | (5, "abrupt") => Ok(3),
        | (_, text) => Err(format!("phase {phase}: monitor failed with `{text}`")),
      },
    }
  }

  fn observe(&self) -> Result<ModelState, String> {
    let wakes = self.task.wakes.lock().expect("wakes").len();
    let phase = self.phase()?;
    Ok(ModelState {
      phase,
      stopped: self.graph.stage(WATCH).is_finalized() && self.graph.stage(MONITOR).is_finalized(),
      monitor: self.monitor_code(phase)?,
      watch: match self.watch.value() {
        | None => 0,
        | Some(Ok(())) => 1,
        | Some(Err(_)) => 2,
      },
      watch_sets: u32::try_from(wakes).expect("wake count"),
      elems: u32::try_from(self.log.lock().expect("log").received.len()).expect("element count"),
      in_callback: self.in_callback,
      callback_runs: self.callback_runs,
    })
  }
}

fn replay_run(rows: &[TraceRow]) -> Result<(), Divergence> {
  let mut harness = ReplayHarness::new();
  for (step, row) in rows.iter().enumerate() {
    let fail = |field: &'static str, expected: String, actual: String| Divergence {
      step,
      action: row.action.clone(),
      field,
      expected,
      actual,
    };
    harness.step(&row.action).map_err(|err| fail("runtime", String::new(), err))?;
    let actual = harness.observe().map_err(|err| fail("runtime", String::new(), err))?;
    let expected = row.st.clone().comparable();
    for ((field, want), (_, got)) in expected.fields().into_iter().zip(actual.fields()) {
      if want != got {
        return Err(fail(field, want, got));
      }
    }
  }
  Ok(())
}

fn load(json: &str) -> TraceMap {
  serde_json::from_str(json).expect("trace JSON")
}

#[test]
fn replays_monitor_watch_termination_positive_traces() {
  let traces = load(include_str!("monitor_watch_termination_traces.json"));
  assert_eq!(traces.len(), 6);
  for (run, rows) in &traces {
    replay_run(rows).unwrap_or_else(|divergence| panic!("{run}: {divergence:?}"));
  }
}

#[test]
fn rejects_monitor_watch_termination_broken_modes() {
  let fixtures: [(&str, Vec<Pinned>); 2] = [
    (
      include_str!("monitor_watch_termination_bug_runs_traces.json"),
      vec![
        ("bugPostStopOverwritesMonitorTest", 2, "bugPostStopOverwritesMonitor", "monitor", "3", "2"),
        ("bugReceiveKeepsInitializedTest", 1, "bugReceiveKeepsInitialized", "monitor", "0", "1"),
        ("bugFailureReportsFinishedTest", 1, "bugFailureReportsFinished", "monitor", "2", "3"),
        ("bugFinishFailsWatchTest", 1, "bugFinishFailsWatch", "watch", "2", "1"),
        ("bugCancelCauseCompletesSuccessTest", 1, "bugCancelCauseCompletesSuccess", "watch", "1", "2"),
        ("bugAbruptLeavesWatchPendingTest", 1, "bugAbruptLeavesWatchPending", "watch", "0", "2"),
        ("bugPostStopRecompletesWatchTest", 2, "bugPostStopRecompletesWatch", "watchSets", "2", "1"),
        ("bugNotifyBeforeCompleteTest", 1, "bugNotifyBeforeComplete", "inCallback", "true", "false"),
      ],
    ),
    (
      include_str!("monitor_watch_termination_cancel_fails_watch_traces.json"),
      vec![("downstreamCancelTest", 2, "downstreamCancel", "watch", "2", "1")],
    ),
  ];
  for (json, expected) in fixtures {
    let traces = load(json);
    assert_eq!(traces.len(), expected.len());
    for (run, step, action, field, want, got) in expected {
      let d = replay_run(&traces[run]).expect_err("defect trace matched the real runtime");
      let observed = (d.step, d.action.as_str(), d.field, d.expected.as_str(), d.actual.as_str());
      assert_eq!(observed, (step, action, field, want, got), "{run}");
    }
  }
}
