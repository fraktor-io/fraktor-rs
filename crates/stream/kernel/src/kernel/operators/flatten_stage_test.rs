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

//! Replay the two-slot model through the interpreter and its real async input queue.

extern crate fraktor_actor;

use std::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  format,
  num::NonZeroUsize,
  string::String,
  sync::{Arc, Mutex, Weak},
  task::{Poll, Waker},
  vec,
  vec::Vec,
};

use fraktor_stream_kernel_domain::port::PortPhase;
use serde::Deserialize;

use super::{FlattenStage, Substream};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  concat_order_mode: usize,
  slot0: usize,
  slot1: usize,
  extra_overflow_slots: usize,
  upstream_pulled: bool,
  upstream_closed: bool,
  downstream_available: bool,
  stage_completed: bool,
  stage_failed: bool,
  dropped_before_execution: bool,
  emitted_count: usize,
  out_of_order_emit_count: usize,
  null_push_count: usize,
  push_without_demand_count: usize,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: State,
}
type Traces = BTreeMap<String, Vec<Row>>;

#[derive(Default)]
struct Signals {
  values: Vec<Option<usize>>,
  demand: bool,
  unsolicited: usize,
  completed: bool,
  failed: bool,
}

struct Sink(Arc<Mutex<Signals>>);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = cx.grab(IN)?;
    let mut log = self.0.lock().unwrap();
    if !log.demand {
      log.unsolicited += 1;
    }
    log.demand = false;
    log.values.push(value);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failed = true;
    Ok(())
  }
}

struct Outer;
impl OutHandler for Outer {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Default)]
struct Input {
  waker: Option<Waker>,
  items: VecDeque<Result<Option<Option<usize>>, StreamError>>,
}

struct Control {
  kind: usize,
  live: Weak<()>,
  input: Arc<Mutex<Input>>,
}

impl Control {
  fn notify(&self, items: impl IntoIterator<Item = Result<Option<Option<usize>>, StreamError>>) {
    let waker = {
      let mut input = self.input.lock().unwrap();
      input.items.extend(items);
      input.waker.clone().unwrap()
    };
    waker.wake_by_ref();
    waker.wake_by_ref();
  }
}

struct Probe {
  graph: GraphInterpreter,
  sources: Vec<Control>,
  signals: Arc<Mutex<Signals>>,
  ordered: bool,
  overtakes: usize,
}

impl Probe {
  fn new(ordered: bool, limit: usize) -> Self {
    let width = NonZeroUsize::new(limit).unwrap();
    let stage = if ordered { FlattenStage::<Option<usize>>::concat(width) } else { FlattenStage::merge(width) };
    let attrs = Attributes::none();
    let env = MaterializationEnv::empty();
    let (logic, _) = stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Outer));
    let signals = Arc::new(Mutex::new(Signals::default()));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Sink(signals.clone())));
    let mut graph = GraphInterpreter::new(
      vec![source, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    Self { graph, sources: vec![], signals, ordered, overtakes: 0 }
  }

  fn attach(&mut self, kind: usize) -> bool {
    let lease = Arc::new(());
    let input = Arc::new(Mutex::new(Input::default()));
    let control = Control { kind, live: Arc::downgrade(&lease), input: input.clone() };
    let source: Substream<Option<usize>> = Box::new(move |cx| {
      let _lease = &lease;
      let mut state = input.lock().unwrap();
      state.waker = Some(cx.waker().clone());
      state.items.pop_front().map_or(Poll::Pending, Poll::Ready)
    });
    let accepted = self.graph.with_stage_context(0, |cx| cx.push(OUT, source)).unwrap().is_ok();
    if accepted {
      self.sources.push(control);
    }
    self.graph.execute(100);
    accepted
  }

  fn active(&self) -> Vec<usize> {
    self.sources.iter().enumerate().filter_map(|(i, s)| s.live.upgrade().map(|_| i)).collect()
  }

  fn wake(&mut self, id: usize, value: bool) {
    if value {
      self.sources[id].notify([Ok(Some(Some(id))), Ok(None)]);
    } else {
      self.sources[id].notify([Ok(None)]);
    }
    assert_eq!(self.graph.async_inputs().len(), 1);
    assert_eq!(self.graph.run_async_inputs(8, 100), 1);
  }

  fn request(&mut self) {
    self.signals.lock().unwrap().demand = true;
    self.graph.with_stage_context(2, |cx| cx.pull(IN).unwrap()).unwrap();
    self.graph.execute(100);
  }

  fn stop(&mut self, fail: bool) {
    for source in &self.sources {
      source.notify([Ok(Some(Some(99)))]);
    }
    assert!(!self.graph.async_inputs().is_empty());
    if fail {
      self.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("outer failed"))).unwrap();
    } else {
      self.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
    }
    self.graph.execute(100);
    assert_eq!(self.graph.run_async_inputs(8, 100), 0);
  }

  fn drive(&mut self, action: &str) {
    let before = self.active();
    let count = self.signals.lock().unwrap().values.len();
    match action {
      | "init" => {},
      | "selectConcatOrderMode" => *self = Self::new(true, 2),
      | "downstreamPull" => self.request(),
      | "attachSubSinkSource" => assert!(self.attach(1)),
      | "addPendingFutureSource" => assert!(self.attach(2)),
      | "inflightFutureSuccessNullCompletesSlot" | "bugPushNullOnFutureNull" => self.wake(before[0], false),
      | "emitFromActiveSource" | "bugReentrantDoublePush" => self.wake(before[0], true),
      | "bugConcatEmitsOutOfOrder" => self.wake(before[1], true),
      | "bugExceedCapacity" => assert!(!self.attach(1)),
      | "onUpstreamFinish" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
      },
      | "stopOrFailCancelsAllInflight" => self.stop(true),
      | "dropQueuedInflightOnCancel" | "bugStopLeaksInflight" => self.stop(false),
      | "idle" => {
        for source in &self.sources {
          source.notify([Ok(None)]);
        }
        assert_eq!(self.graph.run_async_inputs(8, 100), 0);
      },
      | _ => panic!("unknown action {action}"),
    }
    self.graph.execute(100);
    assert!(!self.graph.is_suspended());
    let signals = self.signals.lock().unwrap();
    for id in &signals.values[count..] {
      if self.ordered && *id != before.first().copied() {
        self.overtakes += 1;
      }
    }
  }

  fn observe(&self) -> State {
    let ids = self.active();
    let slot = |i: usize| ids.get(i).map_or(0, |id| self.sources[*id].kind);
    let outer = self.graph.port_state(0);
    let output = self.graph.port_state(1);
    let signals = self.signals.lock().unwrap();
    let cancelled = output.in_closed && !signals.completed && !signals.failed;
    State {
      concat_order_mode: usize::from(self.ordered),
      slot0: slot(0),
      slot1: slot(1),
      extra_overflow_slots: ids.len().saturating_sub(2),
      upstream_pulled: !outer.out_closed && outer.phase == PortPhase::OutReady,
      upstream_closed: outer.out_closed,
      downstream_available: !output.out_closed && output.phase == PortPhase::OutReady,
      stage_completed: signals.completed || cancelled,
      stage_failed: signals.failed,
      dropped_before_execution: cancelled && self.graph.async_inputs().is_empty(),
      emitted_count: signals.values.len(),
      out_of_order_emit_count: self.overtakes,
      null_push_count: signals.values.iter().filter(|v| v.is_none()).count(),
      push_without_demand_count: signals.unsolicited,
    }
  }
}

fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut probe = Probe::new(false, 2);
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
fn replays_flatten_sources() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/substream_flatten_concat_traces.json")).unwrap();
  assert_eq!(traces.len(), 4);
  for (name, rows) in traces {
    assert_eq!(replay(&rows), None, "{name}");
  }
}

#[test]
fn rejects_flatten_defects() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/substream_flatten_concat_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 5);
  for (name, index) in [
    ("bugExceedCapacity", 4),
    ("bugConcatEmitsOutOfOrder", 7),
    ("bugPushNullOnFutureNull", 3),
    ("bugStopLeaksInflight", 3),
    ("bugReentrantDoublePush", 5),
  ] {
    let rows = &traces[&format!("{name}Test")];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!(first, index, "{name}");
    assert_eq!(rows[first].action, name);
    let mut corrected = rows[first].state.clone();
    match name {
      | "bugExceedCapacity" => corrected.extra_overflow_slots = 0,
      | "bugConcatEmitsOutOfOrder" => {
        corrected.out_of_order_emit_count = 0;
        corrected.slot1 = 1;
        corrected.downstream_available = true;
        corrected.emitted_count = 0;
      },
      | "bugPushNullOnFutureNull" => {
        corrected.null_push_count = 0;
        corrected.emitted_count = 0;
        corrected.downstream_available = true;
      },
      | "bugStopLeaksInflight" => corrected.slot0 = 0,
      | "bugReentrantDoublePush" => {
        corrected.push_without_demand_count = 0;
        corrected.emitted_count = 1;
      },
      | _ => panic!("unknown defect"),
    }
    assert_eq!(actual, corrected, "{name}");
  }
}

#[test]
fn one_slot_reopens_after_last_item_and_each_request_releases_one() {
  for ordered in [true, false] {
    let mut p = Probe::new(ordered, 1);
    p.request();
    assert!(p.attach(1));
    assert!(!p.attach(1));
    p.sources[0].notify([Ok(Some(Some(10))), Ok(Some(Some(11))), Ok(None)]);
    assert_eq!(p.graph.run_async_inputs(8, 100), 1);
    assert_eq!(p.signals.lock().unwrap().values, [Some(10)]);
    assert!(!p.observe().upstream_pulled);
    p.request();
    assert_eq!(p.signals.lock().unwrap().values, [Some(10), Some(11)]);
    assert!(p.observe().upstream_pulled);
    assert!(p.active().is_empty());
  }
}

#[test]
fn only_merge_allows_the_second_ready_source_to_pass_the_first() {
  for ordered in [true, false] {
    let mut p = Probe::new(ordered, 2);
    p.request();
    assert!(p.attach(2));
    assert!(p.attach(1));
    p.wake(1, true);
    assert_eq!(p.observe().emitted_count, usize::from(!ordered));
    p.wake(0, true);
    assert_eq!(p.signals.lock().unwrap().values, [Some(if ordered { 0 } else { 1 })]);
    p.request();
    assert_eq!(p.signals.lock().unwrap().values, if ordered { [Some(0), Some(1)] } else { [Some(1), Some(0)] });
    assert!(p.active().is_empty());
  }
}

#[test]
fn inner_failure_and_abrupt_stop_release_pending_sources() {
  for ordered in [false, true] {
    for abrupt in [false, true] {
      let mut p = Probe::new(ordered, 2);
      p.request();
      assert!(p.attach(2));
      assert!(p.attach(1));
      p.sources[0].notify([Err(StreamError::from_message("inner failed"))]);
      if abrupt {
        p.graph.finish();
      } else {
        assert_eq!(p.graph.run_async_inputs(8, 100), 1);
        assert!(p.observe().stage_failed);
      }
      assert!(p.active().is_empty());
      p.drive("idle");
      assert!(p.signals.lock().unwrap().values.is_empty());
    }
  }
}

#[test]
fn dropping_interpreter_releases_every_source_before_queued_wakes_run() {
  for ordered in [false, true] {
    let mut probe = Probe::new(ordered, 2);
    probe.request();
    assert!(probe.attach(2));
    assert!(probe.attach(1));
    for source in &probe.sources {
      source.notify([Ok(Some(Some(99)))]);
    }
    assert_eq!(probe.graph.async_inputs().len(), 2);
    drop(probe.graph);
    for source in probe.sources {
      assert!(source.live.upgrade().is_none());
      source.notify([Ok(None)]);
    }
    assert!(probe.signals.lock().unwrap().values.is_empty());
  }
}

/// An outlet spends its demand on a push that the cancelled sink ignores (`GraphStage.scala:892-893`),
/// so a source that is always ready cannot keep the stage in its loop.
///
/// Two polls are what Pekko does only for the unordered stage. `FlattenConcat` does not pull again
/// after a push (`FlattenConcat.scala:229-233`), so the ordered stage should poll once (#2542).
#[test]
fn an_always_ready_source_is_polled_once_more_after_the_sink_cancelled() {
  const GIVE_UP: usize = 1000;
  for ordered in [false, true] {
    let mut p = Probe::new(ordered, 1);
    p.request();
    let polls = Arc::new(Mutex::new(0));
    let seen = polls.clone();
    let endless: Substream<Option<usize>> = Box::new(move |_| {
      let mut polls = seen.lock().unwrap();
      *polls += 1;
      if *polls < GIVE_UP {
        Poll::Ready(Ok(Some(Some(*polls))))
      } else {
        Poll::Ready(Ok(None))
      }
    });
    // The source reaches the stage before the cancellation of the sink does.
    p.graph.with_stage_context(0, |cx| cx.push(OUT, endless).unwrap()).unwrap();
    p.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
    p.graph.execute(100);

    assert_eq!(*polls.lock().unwrap(), 2, "ordered = {ordered}");
    assert!(p.signals.lock().unwrap().values.is_empty());
    assert!(p.graph.is_completed());
  }
}
