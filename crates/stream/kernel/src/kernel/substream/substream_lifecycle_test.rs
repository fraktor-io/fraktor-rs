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

//! Step-by-step Quint trace replay and negative-control tests for [`SubSource`], [`SubSink`],
//! [`SubSourceOutlet`] and [`SubSinkInlet`] through the real [`GraphInterpreter`].
extern crate fraktor_actor;
use super::{
  sink::{SubSink, SubSinkInlet, SubSinkInletHandler, SubSinkPhase},
  source::{SubSource, SubSourceOutlet, SubSourceOutletHandler, SubSourcePhase},
  SubstreamMaterializedTwiceError,
};
use crate::kernel::{
  attributes::Attributes,
  error::{StreamError, SubscriptionTimeoutError},
  interpreter::{Connection, GraphInterpreter},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use core::error::Error;
use serde::Deserialize;
use std::{
  boxed::Box,
  collections::BTreeMap,
  format,
  string::String,
  sync::{Arc, Mutex},
  time::Duration,
  vec,
  vec::Vec,
};
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  sink_state: usize,
  sink_mat_count: usize,
  sink_double_mat_failed: bool,
  sink_pending_delivered: bool,
  sink_inlet_closed: bool,
  src_state: usize,
  src_mat_count: usize,
  src_double_mat_failed: bool,
  src_timeout_delivered_on_mat: bool,
  src_outlet_closed: bool,
  in_flight_callbacks: usize,
  parent_terminated: bool,
  delivered_while_open_count: usize,
  delivered_while_closed_count: usize,
  reentrant_close_handled: bool,
}
#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: State,
}
type Traces = BTreeMap<String, Vec<Row>>;
#[derive(Default)]
struct ParentLog {
  open_pulls: usize,
  closed_pulls: usize,
  close_on_pull: bool,
  reentrant_closed: bool,
  pushed: Vec<u8>,
}
#[derive(Clone)]
struct Parent(Arc<Mutex<ParentLog>>);
impl SubSourceOutletHandler<u8> for Parent {
  fn on_pull(&mut self, _: &mut StageContext<'_>, outlet: &SubSourceOutlet<u8>) -> Result<(), StreamError> {
    let close = {
      let mut log = self.0.lock().unwrap();
      if outlet.is_closed() {
        log.closed_pulls += 1;
      } else {
        log.open_pulls += 1;
      }
      log.close_on_pull
    };
    if close {
      outlet.complete();
      self.0.lock().unwrap().reentrant_closed = outlet.is_closed();
    }
    Ok(())
  }
}
impl SubSinkInletHandler<u8> for Parent {
  fn on_push(&mut self, _: &mut StageContext<'_>, inlet: &SubSinkInlet<u8>) -> Result<(), StreamError> {
    let element = inlet.grab()?;
    self.0.lock().unwrap().pushed.push(element);
    Ok(())
  }
}
#[derive(Default)]
struct ChildLog {
  pulled: bool,
  cancel: Option<Option<StreamError>>,
  elements: Vec<u8>,
  completed: bool,
  failure: Option<StreamError>,
}
struct Child(Arc<Mutex<ChildLog>>);
impl OutHandler for Child {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().pulled = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().cancel = Some(cause);
    Ok(())
  }
}
impl InHandler for Child {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<u8>(IN)?;
    self.0.lock().unwrap().elements.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failure = Some(err);
    Ok(())
  }
}
struct Island {
  graph: GraphInterpreter,
  log: Arc<Mutex<ChildLog>>,
  started: Option<StreamError>,
}
impl Island {
  fn source(source: &SubSource<u8>) -> Self {
    let attrs = Attributes::none();
    let env = MaterializationEnv::empty();
    let logic = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap().0;
    let log = Arc::new(Mutex::new(ChildLog::default()));
    let mut probe = StageLogic::new(vec![0], vec![]);
    probe.set_in_handler(0, Box::new(Child(log.clone())));
    Self::start(vec![logic, probe], log, |l| l.failure.clone())
  }

  fn sink(sink: &SubSink<u8>) -> Self {
    let attrs = Attributes::none();
    let env = MaterializationEnv::empty();
    let logic = sink.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap().0;
    let log = Arc::new(Mutex::new(ChildLog::default()));
    let mut probe = StageLogic::new(vec![], vec![0]);
    probe.set_out_handler(0, Box::new(Child(log.clone())));
    Self::start(vec![probe, logic], log, |l| l.cancel.clone().flatten())
  }

  fn start(stages: Vec<StageLogic>, log: Arc<Mutex<ChildLog>>, failure: fn(&ChildLog) -> Option<StreamError>) -> Self {
    let mut graph = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    graph.execute(100);
    let started = failure(&log.lock().unwrap());
    Self { graph, log, started }
  }

  fn pump(&mut self) {
    self.graph.run_async_inputs(8, 100);
    self.graph.execute(100);
  }

  fn failed_with<E: Error + 'static>(&self) -> bool {
    self.started.as_ref().is_some_and(|err| err.downcast_ref::<E>().is_some())
  }

  fn bound(&self) -> bool {
    !self.failed_with::<SubstreamMaterializedTwiceError>() && !self.failed_with::<SubscriptionTimeoutError>()
  }
}
struct Probe {
  parent: GraphInterpreter,
  log: Arc<Mutex<ParentLog>>,
  outlet: SubSourceOutlet<u8>,
  inlet: SubSinkInlet<u8>,
  sources: Vec<Island>,
  sinks: Vec<Island>,
}
impl Probe {
  fn new() -> Self {
    let log = Arc::new(Mutex::new(ParentLog::default()));
    let ports = Arc::new(Mutex::new(None));
    let (handler, created) = (Parent(log.clone()), ports.clone());
    let mut logic = StageLogic::new(vec![], vec![]);
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      *created.lock().unwrap() =
        Some((SubSourceOutlet::new(cx, "subOut", handler.clone()), SubSinkInlet::new(cx, "subIn", handler)));
      Ok(())
    });
    let mut parent = GraphInterpreter::new(vec![logic], vec![]);
    parent.init();
    let (outlet, inlet) = ports.lock().unwrap().take().unwrap();
    Self { parent, log, outlet, inlet, sources: Vec::new(), sinks: Vec::new() }
  }

  fn deliver_one(&mut self) {
    assert_eq!(self.parent.run_async_inputs(1, 100), 1);
    self.parent.execute(100);
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "subSinkScheduleRequestBeforeMat" => self.inlet.pull().unwrap(),
      | "subSinkCancelBeforeMat" => self.inlet.cancel(None),
      | "subSinkMaterialize" | "subSinkSecondMaterializeFails" => self.sinks.push(Island::sink(&self.inlet.sink())),
      | "subSourceMaterialize"
      | "subSourceSecondMaterializeFails"
      | "subSourceMaterializeAfterTimeout"
      | "bugAllowSecondMaterialization" => self.sources.push(Island::source(&self.outlet.source())),
      | "subSourceFailBeforeMat" | "bugFailureAsCompletion" => self.outlet.fail(StreamError::from_message("boom")),
      | "subSourceSubscriptionTimeout" | "bugTimeoutLeavesSourceOpen" => self.outlet.timeout(Duration::ZERO),
      | "enqueueInFlightCallback" => self.outlet.source().request_one(),
      | "deliverInFlightCallbackSafe" | "bugDeliverCallbackAfterClose" => self.deliver_one(),
      | "reentrantCallbackCloseOutlet" => {
        self.log.lock().unwrap().close_on_pull = true;
        self.deliver_one();
        self.log.lock().unwrap().close_on_pull = false;
      },
      | "parentStageTerminateClosesChildren" | "bugParentStopLeaksChild" => {
        self.parent.with_stage_context(0, |cx| cx.complete_stage()).unwrap();
        self.parent.execute(100);
      },
      | "idle" => {
        self.parent.execute(100);
      },
      | other => panic!("unknown action {other}"),
    }
    self.sources.iter_mut().chain(self.sinks.iter_mut()).for_each(Island::pump);
  }

  fn observe(&self) -> State {
    let log = self.log.lock().unwrap();
    let sink_bound = |i: &&Island| !i.failed_with::<SubstreamMaterializedTwiceError>();
    State {
      sink_state: match self.inlet.sink().phase() {
        | SubSinkPhase::Uninitialized => 0,
        | SubSinkPhase::RequestOneScheduled => 1,
        | SubSinkPhase::CancelScheduled => 2,
        | SubSinkPhase::Materialized => 3,
      },
      sink_mat_count: self.sinks.iter().filter(sink_bound).count(),
      sink_double_mat_failed: self.sinks.iter().any(Island::failed_with::<SubstreamMaterializedTwiceError>),
      sink_pending_delivered: self.sinks.iter().filter(sink_bound).any(|i| {
        let child = i.log.lock().unwrap();
        child.pulled || child.cancel.is_some()
      }),
      sink_inlet_closed: self.inlet.is_closed(),
      src_state: match self.outlet.source().phase() {
        | SubSourcePhase::Uninitialized => 0,
        | SubSourcePhase::Materialized => 1,
        | SubSourcePhase::Completed => 2,
        | SubSourcePhase::Failed => 3,
        | SubSourcePhase::TimedOut => 4,
      },
      src_mat_count: self.sources.iter().filter(|i| i.bound()).count(),
      src_double_mat_failed: self.sources.iter().any(Island::failed_with::<SubstreamMaterializedTwiceError>),
      src_timeout_delivered_on_mat: self.sources.iter().any(Island::failed_with::<SubscriptionTimeoutError>),
      src_outlet_closed: self.outlet.is_closed(),
      in_flight_callbacks: self.parent.async_inputs().len(),
      parent_terminated: self.parent.stage(0).is_finalized(),
      delivered_while_open_count: log.open_pulls,
      delivered_while_closed_count: log.closed_pulls,
      reentrant_close_handled: log.reentrant_closed,
    }
  }
}
fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut probe = Probe::new();
  for (index, row) in rows.iter().enumerate() {
    probe.drive(&row.action);
    let actual = probe.observe();
    if actual != row.state {
      return Some((index, actual));
    }
  }
  None
}
#[test]
fn replays_substream_lifecycle() {
  let traces: Traces = serde_json::from_str(include_str!("../../../tests/substream_lifecycle_traces.json")).unwrap();
  assert_eq!(traces.len(), 5);
  for (name, rows) in traces {
    if let Some((index, actual)) = replay(&rows) {
      assert_eq!(actual, rows[index].state, "{name} step {index} {}", rows[index].action);
    }
  }
}
#[test]
fn rejects_substream_lifecycle_defects() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/substream_lifecycle_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 5);
  for (name, index) in [
    ("bugFailureAsCompletion", 1),
    ("bugAllowSecondMaterialization", 2),
    ("bugParentStopLeaksChild", 2),
    ("bugDeliverCallbackAfterClose", 4),
    ("bugTimeoutLeavesSourceOpen", 1),
  ] {
    let rows = &traces[&format!("{name}Test")];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!((first, rows[first].action.as_str()), (index, name));
    let mut exp = rows[first].state.clone();
    match name {
      | "bugFailureAsCompletion" => exp.src_state = 3,
      | "bugAllowSecondMaterialization" => (exp.src_mat_count, exp.src_double_mat_failed) = (1, true),
      | "bugParentStopLeaksChild" => (exp.sink_state, exp.sink_inlet_closed, exp.src_outlet_closed) = (2, true, true),
      | "bugDeliverCallbackAfterClose" => exp.delivered_while_closed_count = 0,
      | "bugTimeoutLeavesSourceOpen" => exp.src_outlet_closed = true,
      | _ => panic!("unknown defect"),
    }
    assert_eq!(actual, exp, "{name}");
  }
}
#[test]
fn carries_elements_and_failure_between_parent_and_materialized_substreams() {
  let mut probe = Probe::new();
  probe.sources.push(Island::source(&probe.outlet.source()));
  probe.sinks.push(Island::sink(&probe.inlet.sink()));
  assert!(probe.outlet.push(1).is_err());
  probe.sources[0].graph.with_stage_context(1, |cx| cx.pull(IN).unwrap()).unwrap();
  probe.sources[0].graph.execute(100);
  probe.deliver_one();
  assert!(probe.outlet.is_available());
  probe.outlet.push(7).unwrap();
  probe.inlet.pull().unwrap();
  assert!(probe.inlet.has_been_pulled() && probe.inlet.pull().is_err());
  probe.sinks[0].pump();
  assert!(probe.sinks[0].log.lock().unwrap().pulled);
  probe.sinks[0].graph.with_stage_context(0, |cx| cx.push(OUT, 9_u8).unwrap()).unwrap();
  probe.sinks[0].graph.execute(100);
  probe.deliver_one();
  probe.sources[0].pump();
  assert_eq!(probe.sources[0].log.lock().unwrap().elements, vec![7]);
  assert_eq!(probe.log.lock().unwrap().pushed, vec![9]);
  assert!(!probe.inlet.is_available() && probe.inlet.grab().is_err());
  probe.outlet.fail(StreamError::from_message("boom"));
  probe.sources[0].pump();
  assert!(probe.sources[0].log.lock().unwrap().failure.is_some());
  probe.sinks[0].graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
  probe.sinks[0].graph.execute(100);
  probe.deliver_one();
  assert!(probe.inlet.is_closed() && probe.parent.stage(0).is_finalized());
}
#[test]
fn failed_parent_fails_open_sub_outlets_and_cancels_open_sub_inlets_with_its_cause() {
  let cause = StreamError::from_message("parent failed");
  let mut running = Probe::new();
  running.sources.push(Island::source(&running.outlet.source()));
  running.sinks.push(Island::sink(&running.inlet.sink()));
  let failure = cause.clone();
  running.parent.with_stage_context(0, |cx| cx.fail_stage(failure)).unwrap();
  running.parent.execute(100);
  running.sources.iter_mut().chain(running.sinks.iter_mut()).for_each(Island::pump);
  assert!(running.outlet.is_closed() && running.inlet.is_closed() && running.parent.stage(0).is_finalized());
  assert!(running.sources[0].log.lock().unwrap().failure.as_ref().is_some_and(|err| err.same_instance(&cause)));
  assert!(running.sinks[0].log.lock().unwrap().cancel.clone().flatten().is_some_and(|err| err.same_instance(&cause)));
  let mut idle = Probe::new();
  let failure = cause.clone();
  idle.parent.with_stage_context(0, |cx| cx.fail_stage(failure)).unwrap();
  idle.parent.execute(100);
  assert_eq!(format!("{:?}", idle.outlet.source()), "SubSource { phase: Failed }");
  assert_eq!(format!("{:?}", idle.inlet.sink()), "SubSink { phase: CancelScheduled }");
  assert!(Island::source(&idle.outlet.source()).started.is_some_and(|err| err.same_instance(&cause)));
  assert!(Island::sink(&idle.inlet.sink()).started.is_some_and(|err| err.same_instance(&cause)));
}
