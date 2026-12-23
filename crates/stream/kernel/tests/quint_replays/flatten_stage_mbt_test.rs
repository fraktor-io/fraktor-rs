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

//! Replays `crates/stream/kernel/specs/substream_flatten_concat.qnt` on `FlattenStage`.
//!
//! The inner sources wake the stage through its real async input queue. Each source answers only
//! what the stage asked it for, and the replay compares the slots, the ports, the signals of the
//! sink, and which sources owe an element.

extern crate fraktor_actor;

use std::{
  collections::VecDeque,
  num::NonZeroUsize,
  result,
  sync::{Arc, Mutex, Weak},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{
    flatten::{FlattenSource, FlattenStage, SourceDemand},
    FlowStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::port::PortPhase;
use quint_connect::{
  runner::{run_test, Config, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::replay::{agreed_actions, assert_every_divergence, Divergence, LoggedDriver, SharedLog, SEED};

const SPEC: &str = "specs/substream_flatten_concat.qnt";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
/// Slot kinds of the spec.
const SUBSINK: i64 = 1;
const PENDING_FUTURE: i64 = 2;
const ENDED: i64 = 3;
const FAILED: i64 = 4;

type Item = result::Result<Option<Option<usize>>, StreamError>;

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  concat_order_mode: i64,
  slot0: i64,
  slot1: i64,
  extra_overflow_slots: i64,
  upstream_pulled: bool,
  upstream_closed: bool,
  downstream_available: bool,
  stage_completed: bool,
  stage_failed: bool,
  dropped_before_execution: bool,
  emitted_count: i64,
  out_of_order_emit_count: i64,
  null_push_count: i64,
  push_without_demand_count: i64,
  requested0: bool,
  requested1: bool,
}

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
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    let value = cx.grab(IN)?;
    let mut log = self.0.lock().unwrap();
    if !log.demand {
      log.unsolicited += 1;
    }
    log.demand = false;
    log.values.push(value);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> result::Result<(), StreamError> {
    self.0.lock().unwrap().failed = true;
    Ok(())
  }
}

struct Outer;
impl OutHandler for Outer {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Default)]
struct Input {
  waker: Option<Waker>,
  items: VecDeque<Item>,
  /// The stage asked for an element and has not received one yet.
  requested: bool,
  /// How many elements the stage asked for.
  asked: usize,
}

impl Input {
  /// Gives an element only for a request, and an end at any time.
  fn answer(&mut self, cx: &mut Context<'_>, demand: SourceDemand) -> Poll<Item> {
    let requested = demand == SourceDemand::Asked;
    self.waker = Some(cx.waker().clone());
    self.asked += usize::from(requested && !self.requested);
    self.requested = requested;
    match self.items.front() {
      | Some(Ok(Some(_))) if !requested => return Poll::Pending,
      | Some(_) => self.requested = false,
      | None => {},
    }
    self.items.pop_front().map_or(Poll::Pending, Poll::Ready)
  }
}

struct Control {
  kind: i64,
  live: Weak<()>,
  input: Arc<Mutex<Input>>,
}

impl Control {
  fn notify(&self, items: impl IntoIterator<Item = Item>) {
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

  fn attach(&mut self, kind: i64) -> bool {
    self.attach_with(kind, [])
  }

  /// Attaches a source that already holds `items`.
  fn attach_with(&mut self, kind: i64, items: impl IntoIterator<Item = Item>) -> bool {
    let lease = Arc::new(());
    let input = Arc::new(Mutex::new(Input { items: items.into_iter().collect(), ..Input::default() }));
    let control = Control { kind, live: Arc::downgrade(&lease), input: input.clone() };
    let source: FlattenSource<Option<usize>> = Box::new(move |cx, demand| {
      let _lease = &lease;
      input.lock().unwrap().answer(cx, demand)
    });
    let accepted = self.graph.with_stage_context(0, |cx| cx.push(OUT, source)).unwrap().is_ok();
    if accepted {
      self.sources.push(control);
    }
    self.graph.execute(100);
    accepted
  }

  fn pulls_outer(&self) -> bool {
    let outer = self.graph.port_state(0);
    !outer.out_closed && outer.phase == PortPhase::OutReady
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

  /// Ends the stage while every source has an unread notification.
  fn stop(&mut self, fail: bool) {
    let active = self.active();
    for id in &active {
      self.sources[*id].notify([Ok(Some(Some(99)))]);
    }
    if !fail {
      self.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
    } else if self.graph.port_state(0).out_closed {
      // The outer source has ended, so only the first inner one can fail the stage.
      let mut input = self.sources[active[0]].input.lock().unwrap();
      input.items.clear();
      input.items.push_back(Err(StreamError::from_message("inner failed")));
      drop(input);
      assert!(self.graph.run_async_inputs(8, 100) > 0);
    } else {
      self.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("outer failed"))).unwrap();
    }
    self.graph.execute(100);
    assert_eq!(self.graph.run_async_inputs(8, 100), 0, "a stopped stage reads no notification");
  }

  /// Returns the source that emits next: the first one, unless an unordered stage has a running
  /// source behind a pending one.
  fn emitter(&self) -> usize {
    let active = self.active();
    let running = |id: &&usize| self.sources[**id].kind == SUBSINK;
    if self.ordered {
      active[0]
    } else {
      active.iter().find(running).copied().unwrap_or(active[0])
    }
  }

  fn asked(&self) -> Vec<usize> {
    self.sources.iter().map(|source| source.input.lock().unwrap().asked).collect()
  }

  fn drive(&mut self, action: &str) {
    let before = self.active();
    let count = self.signals.lock().unwrap().values.len();
    match action {
      | "SelectConcatOrderMode" => *self = Self::new(true, 2),
      | "DownstreamPull" => self.request(),
      | "AttachSubSinkSource" | "BugConcatAsksWaitingSource" => assert!(self.attach(SUBSINK)),
      | "AddPendingFutureSource" => assert!(self.attach(PENDING_FUTURE)),
      | "InflightFutureSuccessNullCompletesSlot" | "BugPushNullOnFutureNull" => {
        let pending = before.iter().find(|id| self.sources[**id].kind == PENDING_FUTURE);
        self.wake(*pending.expect("a pending future"), false);
      },
      | "EmitFromActiveSource"
      | "BugReentrantDoublePush"
      | "BugConcatReleasesEndedSourceEarly"
      | "BugConcatForgetsPromotedSource" => self.wake(self.emitter(), true),
      | "EmitAndKeepSource" | "BugConcatReadsAhead" => {
        let id = self.emitter();
        self.sources[id].notify([Ok(Some(Some(id)))]);
        assert_eq!(self.graph.run_async_inputs(8, 100), 1);
      },
      | "WaitingSourceFails" | "BugConcatFailsForWaitingSource" => {
        self.sources[before[1]].notify([Err(StreamError::from_message("inner failed"))]);
        assert_eq!(self.graph.run_async_inputs(8, 100), 1);
        self.sources[before[1]].kind = FAILED;
      },
      | "WaitingSourceEnds" => {
        self.wake(before[1], false);
        self.sources[before[1]].kind = ENDED;
      },
      | "BugConcatEmitsOutOfOrder" => self.wake(before[1], true),
      | "BugExceedCapacity" => assert!(!self.attach(SUBSINK)),
      | "OnUpstreamFinish" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
      },
      | "StopOrFailCancelsAllInflight" => self.stop(true),
      | "DropQueuedInflightOnCancel" | "BugStopLeaksInflight" => self.stop(false),
      | "Idle" => {
        if self.graph.with_stage_context(1, |_| ()).is_none() {
          for source in self.sources.iter().filter(|source| source.input.lock().unwrap().waker.is_some()) {
            source.notify([Ok(None)]);
          }
          assert_eq!(self.graph.run_async_inputs(8, 100), 0);
        }
      },
      | _ => panic!("the driver does not know the action `{action}`"),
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
}

struct FlattenDriver(Probe);

impl Driver for FlattenDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => self.0 = Probe::new(false, 2),
      | action => self.0.drive(action),
    }
    Ok(())
  }
}

impl State<FlattenDriver> for Observed {
  fn from_driver(driver: &FlattenDriver) -> Result<Self> {
    let probe = &driver.0;
    let ids = probe.active();
    let slot = |i: usize| ids.get(i).map_or(0, |id| probe.sources[*id].kind);
    let requested = |i: usize| ids.get(i).is_some_and(|id| probe.sources[*id].input.lock().unwrap().requested);
    let outer = probe.graph.port_state(0);
    let output = probe.graph.port_state(1);
    let signals = probe.signals.lock().unwrap();
    let cancelled = output.in_closed && !signals.completed && !signals.failed;
    Ok(Self {
      concat_order_mode: i64::from(probe.ordered),
      slot0: slot(0),
      slot1: slot(1),
      extra_overflow_slots: i64::try_from(ids.len().saturating_sub(2))?,
      upstream_pulled: !outer.out_closed && outer.phase == PortPhase::OutReady,
      upstream_closed: outer.out_closed,
      downstream_available: !output.out_closed && output.phase == PortPhase::OutReady,
      stage_completed: signals.completed || cancelled,
      stage_failed: signals.failed,
      dropped_before_execution: cancelled && probe.graph.async_inputs().is_empty(),
      emitted_count: i64::try_from(signals.values.len())?,
      out_of_order_emit_count: i64::try_from(probe.overtakes)?,
      null_push_count: i64::try_from(signals.values.iter().filter(|value| value.is_none()).count())?,
      push_without_demand_count: i64::try_from(signals.unsolicited)?,
      requested0: requested(0),
      requested1: requested(1),
    })
  }
}

/// Replays the named run of the spec.
fn replay_run(run: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(FlattenDriver(Probe::new(false, 2)), &log);
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  };
  (run_test(driver, config), log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flatten_runs_replay_on_stage() {
  for run in [
    "flattenMergeBreadthAndDrainTest",
    "flattenConcatNullFutureAndOrderTest",
    "stopCancelsAllInflightTest",
    "dropQueuedInflightOnCancelTest",
    "flattenConcatAsksOnRequestTest",
    "flattenMergeAsksAgainTest",
    "flattenConcatEndedWaitingSourceTest",
    "flattenConcatFailedWaitingSourceTest",
  ] {
    let (outcome, log) = replay_run(run);
    assert!(agreed_actions(outcome, log).len() > 2, "{run}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flatten_walks_replay_on_stage() {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(FlattenDriver(Probe::new(false, 2)), &log);
  let config = Config {
    test_name: "substream_flatten_concat step".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: None,
      step: Some("step".into()),
      max_samples: Some(4000),
      max_steps: Some(16),
      seed: SEED.into(),
    },
  };
  let outcome = run_test(driver, config);
  let expected = [
    "AddPendingFutureSource",
    "AttachSubSinkSource",
    "DownstreamPull",
    "DropQueuedInflightOnCancel",
    "EmitAndKeepSource",
    "EmitFromActiveSource",
    "Idle",
    "InflightFutureSuccessNullCompletesSlot",
    "Init",
    "OnUpstreamFinish",
    "SelectConcatOrderMode",
    "StopOrFailCancelsAllInflight",
    "WaitingSourceEnds",
    "WaitingSourceFails",
  ];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());
}

/// Each run takes one step that breaks a rule, and the stage must part from it at that step.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flatten_rejects_broken_modes() {
  for (mutant, fields) in [
    ("BugExceedCapacity", &["extraOverflowSlots"] as &[&str]),
    ("BugConcatEmitsOutOfOrder", &["downstreamAvailable", "emittedCount", "outOfOrderEmitCount", "slot1"]),
    ("BugPushNullOnFutureNull", &["downstreamAvailable", "emittedCount", "nullPushCount"]),
    ("BugStopLeaksInflight", &["requested0", "slot0"]),
    ("BugReentrantDoublePush", &["emittedCount", "pushWithoutDemandCount", "requested0"]),
    ("BugConcatReadsAhead", &["requested0"]),
    ("BugConcatAsksWaitingSource", &["requested1"]),
    ("BugConcatReleasesEndedSourceEarly", &["slot0"]),
    (
      "BugConcatFailsForWaitingSource",
      &["downstreamAvailable", "requested0", "slot0", "slot1", "stageFailed", "upstreamClosed"],
    ),
    ("BugConcatForgetsPromotedSource", &["requested0"]),
  ] {
    let (outcome, log) = replay_run(&format!("b{}Test", &mutant[1..]));
    assert_every_divergence(mutant, outcome, log, &[Divergence::new(mutant, fields)]);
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
    assert!(!p.pulls_outer());
    p.request();
    assert_eq!(p.signals.lock().unwrap().values, [Some(10), Some(11)]);
    assert!(p.pulls_outer());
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
    assert_eq!(p.signals.lock().unwrap().values.len(), usize::from(!ordered));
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
        assert!(p.signals.lock().unwrap().failed);
      }
      assert!(p.active().is_empty());
      p.drive("Idle");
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
/// so a source that is always ready cannot keep the stage in its loop. An unordered stage has asked
/// it again by then (`StreamOfStreams.scala:216-221`), an ordered one has not
/// (`FlattenConcat.scala:229-233`).
#[test]
fn an_always_ready_source_is_not_read_on_after_the_sink_cancelled() {
  const GIVE_UP: usize = 1000;
  for (ordered, asked) in [(false, 2), (true, 1)] {
    let mut p = Probe::new(ordered, 1);
    p.request();
    // The source reaches the stage before the cancellation of the sink does.
    let elements = Arc::new(Mutex::new(0));
    let seen = elements.clone();
    let endless: FlattenSource<Option<usize>> = Box::new(move |_, demand| {
      if demand == SourceDemand::Idle {
        return Poll::Pending;
      }
      let mut elements = seen.lock().unwrap();
      *elements += 1;
      Poll::Ready(Ok((*elements < GIVE_UP).then_some(Some(*elements))))
    });
    p.graph.with_stage_context(0, |cx| cx.push(OUT, endless).unwrap()).unwrap();
    p.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
    p.graph.execute(100);

    assert_eq!(*elements.lock().unwrap(), asked, "ordered = {ordered}");
    assert!(p.signals.lock().unwrap().values.is_empty());
    assert!(p.graph.is_completed());
  }
}

/// The numbers are those of `flatMapConcat` and `flatMapMerge` in the published artifact of Pekko
/// 2.0.0, for inner sources that are always ready.
#[test]
fn an_ordered_stage_asks_only_the_first_source_and_once_for_each_request() {
  let endless = |id: usize| (0..100).map(move |_| Ok(Some(Some(id))));
  let mut p = Probe::new(true, 3);
  p.request();
  for id in 0..3 {
    assert!(p.attach_with(SUBSINK, endless(id)));
  }
  assert_eq!(p.asked(), [1, 0, 0]);
  p.request();
  assert_eq!(p.asked(), [2, 0, 0]);

  let mut p = Probe::new(false, 1);
  p.request();
  assert!(p.attach_with(SUBSINK, endless(0)));
  assert_eq!(p.asked(), [2]);
}

/// A source that ends with its last element is replaced at once, and the next one is asked without
/// a request from downstream (`FlattenConcat.scala:334-337`).
#[test]
fn the_next_source_is_asked_when_it_becomes_the_first() {
  let mut p = Probe::new(true, 2);
  p.request();
  assert!(p.attach(SUBSINK));
  assert!(p.attach_with(SUBSINK, [Ok(Some(Some(1))), Ok(None)]));
  assert_eq!(p.asked(), [1, 0]);
  p.wake(0, true);
  assert_eq!(p.asked(), [1, 1]);
  assert_eq!(p.signals.lock().unwrap().values, [Some(0)]);

  p.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
  p.graph.execute(100);
  p.request();
  assert_eq!(p.signals.lock().unwrap().values, [Some(0), Some(1)]);
  assert!(p.signals.lock().unwrap().completed, "the last source ended with its element");
}

/// `FlattenConcat` looks at a source that ended or failed behind another one only when downstream
/// requests, while `FlattenMerge` sees it at once.
#[test]
fn an_ordered_stage_sees_the_end_of_a_waiting_source_with_the_next_request() {
  for ordered in [true, false] {
    for fails in [true, false] {
      let mut p = Probe::new(ordered, 2);
      p.request();
      assert!(p.attach(SUBSINK));
      let end = if fails { Err(StreamError::from_message("inner failed")) } else { Ok(None) };
      assert!(p.attach_with(SUBSINK, [end]));
      if ordered || !fails {
        p.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
        p.graph.execute(100);
        p.wake(0, true);
      }
      let ended = |p: &Probe| {
        let signals = p.signals.lock().unwrap();
        if fails {
          signals.failed
        } else {
          signals.completed
        }
      };
      assert_eq!(ended(&p), !ordered, "ordered = {ordered}, fails = {fails}");
      if ordered {
        p.request();
        assert!(ended(&p), "fails = {fails}");
      }
    }
  }
}

/// A source that gives an element without a request fails, like a stage that pushes without a pull
/// (`GraphStage.scala:872-893`). Behind another source, that failure waits for the next request.
#[test]
fn a_source_that_ignores_the_demand_fails() {
  for waiting in [false, true] {
    let mut p = Probe::new(true, 2);
    p.request();
    if waiting {
      assert!(p.attach(SUBSINK));
    }
    let eager: FlattenSource<Option<usize>> = Box::new(|_, _| Poll::Ready(Ok(Some(Some(7)))));
    p.graph.with_stage_context(0, |cx| cx.push(OUT, eager)).unwrap().unwrap();
    p.graph.execute(100);
    if waiting {
      assert!(!p.signals.lock().unwrap().failed);
      p.wake(0, true);
      p.request();
    }
    let signals = p.signals.lock().unwrap();
    assert!(signals.failed, "waiting = {waiting}");
    assert_eq!(signals.values, [Some(if waiting { 0 } else { 7 })], "waiting = {waiting}");
  }
}
