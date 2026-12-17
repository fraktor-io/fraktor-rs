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

//! Step-by-step Quint trace replay and negative-control tests for [`GroupByStage`] and
//! [`SplitStage`] through the real [`GraphInterpreter`].
extern crate fraktor_actor;
use super::{GroupByStage, SplitDecision, SplitStage, SubstreamEvent, SubstreamHandle, TooManySubstreamsOpenError};
use crate::kernel::{
  attributes::{Attributes, SupervisionStrategyAttribute},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_stream_kernel_domain::port::PortPhase;
use serde::Deserialize;
use std::{
  boxed::Box,
  collections::BTreeMap,
  format,
  num::NonZeroUsize,
  string::String,
  sync::{Arc, Mutex},
  vec,
  vec::Vec,
};
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
#[derive(Clone, Debug, PartialEq, Eq)]
enum Item {
  Key(u8),
  Split,
  Fail,
}
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  op_mode: usize,
  allow_recreation: bool,
  eager_cancel: bool,
  sub0: usize,
  sub1: usize,
  closed_substreams: usize,
  next_elem_owner: isize,
  keep_going: bool,
  split_rollover_count: usize,
  parent_in_pulled: bool,
  parent_pull_overlap_count: usize,
  upstream_closed: bool,
  downstream_closed: bool,
  stage_completed: bool,
  stage_failed: bool,
  group_by_opened_over_budget: bool,
}
#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: State,
}
type Traces = BTreeMap<String, Vec<Row>>;
#[derive(Default)]
struct IoLog {
  pending: bool,
  overlaps: usize,
  handles: Vec<SubstreamHandle<Item>>,
  completed: bool,
  failed: bool,
  failure: Option<StreamError>,
}
struct Io(Arc<Mutex<IoLog>>);
impl OutHandler for Io {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut l = self.0.lock().unwrap();
    l.overlaps += usize::from(l.pending);
    l.pending = true;
    Ok(())
  }
}
impl InHandler for Io {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().handles.push(cx.grab::<SubstreamHandle<Item>>(IN)?);
    Ok(())
  }
  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }
  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    let mut l = self.0.lock().unwrap();
    (l.failed, l.failure) = (true, Some(err));
    Ok(())
  }
}
struct Probe {
  graph: GraphInterpreter,
  log: Arc<Mutex<IoLog>>,
  op_mode: usize,
  allow_recreation: bool,
  eager_cancel: bool,
  slots: [Option<(SubstreamHandle<Item>, u8, bool)>; 2],
  closed: usize,
  next_owner: isize,
  rollovers: usize,
  next_key: u8,
}
fn pred(i: &Item) -> Result<bool, StreamError> {
  match i {
    | Item::Split => Ok(true),
    | Item::Fail => Err(StreamError::from_message("pred")),
    | Item::Key(_) => Ok(false),
  }
}
impl Probe {
  fn new(op_mode: usize, allow_recreation: bool, eager_cancel: bool, resuming: bool) -> Self {
    let dec = if resuming { SupervisionDecider::resuming() } else { SupervisionDecider::stopping() };
    let attrs = Attributes::from_attribute(SupervisionStrategyAttribute::new(dec));
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(&attrs, &env);
    let logic = match op_mode {
      | 0 => GroupByStage::<Item, u8>::new(NonZeroUsize::new(2).unwrap(), |i| match i {
        | Item::Key(k) => Ok(*k),
        | Item::Split => Ok(0),
        | Item::Fail => Err(StreamError::from_message("key")),
      })
      .with_allow_closed_substream_recreation(allow_recreation)
      .create_logic_and_materialized_value(0, 1, &cx),
      | 1 => SplitStage::when(pred).create_logic_and_materialized_value(0, 1, &cx),
      | _ => SplitStage::after(pred).create_logic_and_materialized_value(0, 1, &cx),
    }
    .unwrap()
    .0;
    let log = Arc::new(Mutex::new(IoLog::default()));
    let (mut src, mut sink) = (StageLogic::new(vec![], vec![0]), StageLogic::new(vec![1], vec![]));
    src.set_out_handler(0, Box::new(Io(log.clone())));
    sink.set_in_handler(0, Box::new(Io(log.clone())));
    let mut graph = GraphInterpreter::new(
      vec![src, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    Self {
      graph,
      log,
      op_mode,
      allow_recreation,
      eager_cancel,
      slots: [None, None],
      closed: 0,
      next_owner: -1,
      rollovers: 0,
      next_key: 0,
    }
  }
  fn push(&mut self, item: Item) {
    let out = self.graph.port_state(1);
    if !out.in_closed && !out.out_closed && out.phase != PortPhase::OutReady {
      self.run_stage_op(2, |cx| cx.pull(IN).unwrap());
    }
    self.log.lock().unwrap().pending = false;
    self.run_stage_op(0, |cx| cx.push(OUT, item).unwrap());
  }
  fn take_handle(&mut self) -> Option<SubstreamHandle<Item>> {
    let mut l = self.log.lock().unwrap();
    (!l.handles.is_empty()).then(|| l.handles.remove(0))
  }
  fn sync_closed(&mut self) {
    for (i, s) in self.slots.iter_mut().enumerate() {
      if s.as_ref().is_some_and(|(h, _, _)| h.is_closed()) {
        *s = None;
        if self.next_owner == i as isize {
          self.next_owner = -1;
        }
      }
    }
  }
  fn run_async(&mut self) {
    self.graph.run_async_inputs(8, 100);
    self.graph.execute(100);
    self.sync_closed();
  }
  fn run_stage_op(&mut self, stage: usize, op: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, op).unwrap();
    self.graph.execute(100);
    self.sync_closed();
  }
  fn slot_state(&self, i: usize) -> usize {
    match &self.slots[i] {
      | Some((h, _, false)) if !h.is_closed() => 1,
      | Some((h, _, true)) if !h.is_closed() => 2,
      | _ => 0,
    }
  }
  fn pull_sub(&mut self, h: &SubstreamHandle<Item>) {
    h.pull();
    self.run_async();
  }
  fn push_open(&mut self, item: Item) -> SubstreamHandle<Item> {
    self.push(item);
    self.take_handle().unwrap()
  }
  fn open_into(&mut self, idx: usize) {
    let key = self.next_key;
    self.next_key = key.wrapping_add(1);
    let h = self.push_open(Item::Key(key));
    self.slots[idx] = Some((h, key, false));
  }
  fn drive(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "configureSplitEagerCancel" => *self = Self::new(1, false, true, false),
      | "configureSplitAfter" => *self = Self::new(2, false, false, true),
      | "enableRecreationMode" => *self = Self::new(0, true, false, false),
      | "openSubstream" => self.open_into(usize::from(self.slots[0].is_some())),
      | "splitRolloverToNextSubstream" => {
        self.slots[0].as_ref().unwrap().0.pull();
        self.run_async();
        self.push(Item::Split);
        self.open_into(0);
        self.rollovers += 1;
      },
      | "rejectOverMaxSubstreamsStop" | "bugExceedMaxSubstreams" => {
        self.next_key = self.next_key.wrapping_add(1);
        self.push(Item::Key(self.next_key.wrapping_sub(1)));
      },
      | "resumeSkipOnError" => self.push(Item::Fail),
      | "holdNextElementBackpressure" => {
        let t = usize::from(self.slot_state(0) != 2);
        self.push(Item::Key(self.slots[t].as_ref().unwrap().1));
        assert!(self.slots[t].as_ref().unwrap().0.poll_event().is_none());
        self.next_owner = t as isize;
      },
      | "substreamPullDeliversPending" | "bugReentrantDoublePull" => {
        let idx = match (self.slot_state(0), self.slot_state(1), self.next_owner) {
          | (1, _, _) | (2, _, 0) => 0,
          | (_, 1, _) | (_, 2, 1) => 1,
          | (2, _, _) => 0,
          | _ => 1,
        };
        let (was_first, was_held) =
          (self.slot_state(idx) == 1, self.slot_state(idx) == 2 && self.next_owner == idx as isize);
        self.slots[idx].as_ref().unwrap().0.pull();
        self.run_async();
        if let Some((h, _, delivered)) = self.slots[idx].as_mut() {
          if was_first || was_held {
            assert!(matches!(h.poll_event(), Some(SubstreamEvent::Element(_))));
          }
          *delivered |= was_first;
        }
        self.next_owner = if was_held { -1 } else { self.next_owner };
      },
      | "substreamCancelOrTimeout" => {
        let idx = usize::from(self.slots[1].is_some());
        let (h, _, _) = self.slots[idx].take().unwrap();
        h.cancel(None);
        self.closed += usize::from(self.op_mode == 0 && !self.allow_recreation);
        self.next_owner = if self.next_owner == idx as isize { -1 } else { self.next_owner };
        self.run_async();
        assert!(h.is_closed());
      },
      | "onUpstreamFinish" | "bugCompleteDroppingFirstPush" => {
        self.log.lock().unwrap().pending = false;
        self.run_stage_op(0, |cx| cx.complete(OUT));
      },
      | "onMasterDownstreamCancel" => self.run_stage_op(2, |cx| cx.cancel(IN, None)),
      | "onUpstreamFailureAbort" | "bugAbortLeaksActiveSubstream" => {
        self.log.lock().unwrap().pending = false;
        self.run_stage_op(0, |cx| cx.fail(OUT, StreamError::from_message("fail")));
      },
      | "idle" => {
        self.graph.execute(100);
      },
      | other => panic!("unknown action {other}"),
    }
    assert!(!self.graph.is_suspended());
  }
  fn observe(&self) -> State {
    let (in_p, out_p) = (self.graph.port_state(0), self.graph.port_state(1));
    let l = self.log.lock().unwrap();
    let (sub0, sub1) = (self.slot_state(0), self.slot_state(1));
    let active = usize::from(sub0 != 0) + usize::from(sub1 != 0);
    State {
      op_mode: self.op_mode,
      allow_recreation: self.allow_recreation,
      eager_cancel: self.eager_cancel,
      sub0,
      sub1,
      closed_substreams: self.closed,
      next_elem_owner: self.next_owner,
      keep_going: self.graph.stage(1).shutdown_counter().keep_going,
      split_rollover_count: self.rollovers,
      parent_in_pulled: !in_p.out_closed && in_p.phase == PortPhase::OutReady,
      parent_pull_overlap_count: l.overlaps,
      upstream_closed: in_p.out_closed,
      downstream_closed: out_p.in_closed,
      stage_completed: !l.failed && (l.completed || (in_p.out_closed && out_p.in_closed && active == 0)),
      stage_failed: l.failed,
      group_by_opened_over_budget: self.op_mode == 0 && (active + self.closed > 2),
    }
  }
}
fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut probe = Probe::new(0, false, false, rows.iter().any(|r| r.action == "resumeSkipOnError"));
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
fn replays_substream_groupby_split() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/substream_groupby_split_traces.json")).unwrap();
  assert_eq!(traces.len(), 6);
  for (name, rows) in traces {
    assert_eq!(replay(&rows), None, "{name}");
  }
}
#[test]
fn rejects_substream_groupby_split_defects() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/substream_groupby_split_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 4);
  for (name, index) in [
    ("bugExceedMaxSubstreams", 3),
    ("bugCompleteDroppingFirstPush", 2),
    ("bugAbortLeaksActiveSubstream", 2),
    ("bugReentrantDoublePull", 4),
  ] {
    let rows = &traces[&format!("{name}Test")];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!((first, rows[first].action.as_str()), (index, name));
    let mut exp = rows[first].state.clone();
    match name {
      | "bugExceedMaxSubstreams" => {
        (exp.sub0, exp.sub1, exp.closed_substreams, exp.keep_going) = (0, 0, 0, false);
        (exp.upstream_closed, exp.downstream_closed, exp.stage_failed, exp.group_by_opened_over_budget) =
          (true, true, true, false);
      },
      | "bugCompleteDroppingFirstPush" => (exp.keep_going, exp.stage_completed) = (true, false),
      | "bugAbortLeaksActiveSubstream" => exp.sub0 = 0,
      | "bugReentrantDoublePull" => exp.parent_pull_overlap_count = 0,
      | _ => panic!("unknown defect"),
    }
    assert_eq!(actual, exp, "{name}");
  }
}
#[test]
fn verifies_closed_key_skip_split_when_and_abrupt_stop() {
  let mut gb = Probe::new(0, false, false, false);
  let h1 = gb.push_open(Item::Key(1));
  h1.cancel(None);
  gb.run_async();
  gb.push(Item::Key(1));
  assert!(h1.is_closed() && gb.take_handle().is_none() && gb.observe().parent_in_pulled);
  let h2 = gb.push_open(Item::Key(2));
  gb.push(Item::Key(3));
  let err = gb.log.lock().unwrap().failure.clone().unwrap();
  assert_eq!(err.downcast_ref::<TooManySubstreamsOpenError>().unwrap().max_substreams(), 2);
  assert!(h2.is_closed());
  assert_eq!(SplitStage::when(pred).decision(), SplitDecision::SplitBefore);
  let mut sp = Probe::new(1, false, false, true);
  let s0 = sp.push_open(Item::Key(1));
  sp.pull_sub(&s0);
  sp.pull_sub(&s0);
  let s1 = sp.push_open(Item::Split);
  sp.pull_sub(&s1);
  assert!(matches!(s0.poll_event(), Some(SubstreamEvent::Element(Item::Key(1)))));
  assert!(matches!(s0.poll_event(), Some(SubstreamEvent::Complete)));
  assert!(matches!(s1.poll_event(), Some(SubstreamEvent::Element(Item::Split))));
  sp.graph.finish();
  assert!(s1.is_closed());
  let mut sa = Probe::new(2, false, false, true);
  let a0 = sa.push_open(Item::Split);
  sa.run_stage_op(2, |cx| cx.pull(IN).unwrap());
  sa.pull_sub(&a0);
  assert!(a0.is_closed() && sa.observe().parent_in_pulled);
  assert!(!sa.push_open(Item::Key(7)).is_closed());
  let mut sc = Probe::new(2, false, false, true);
  let c0 = sc.push_open(Item::Split);
  sc.run_stage_op(2, |cx| cx.cancel(IN, None));
  sc.pull_sub(&c0);
  assert!(c0.is_closed() && sc.observe().stage_completed);
  let mut gc = Probe::new(0, false, false, false);
  let g0 = gc.push_open(Item::Key(1));
  gc.pull_sub(&g0);
  gc.run_stage_op(2, |cx| cx.cancel(IN, None));
  gc.pull_sub(&g0);
  gc.push(Item::Key(2));
  assert!(gc.observe().parent_in_pulled);
  gc.run_stage_op(0, |cx| cx.complete(OUT));
  assert!(g0.is_closed() && gc.observe().stage_completed);
}
