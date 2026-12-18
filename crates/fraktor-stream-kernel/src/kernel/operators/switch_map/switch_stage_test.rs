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

//! Replays every `switch_map.qnt` run through the real [`SwitchStage`] logic in a
//! [`GraphInterpreter`], and rejects each defect run at its defect step.

extern crate fraktor_actor;

use std::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  format, mem, ptr,
  string::String,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
  thread,
  time::Duration,
  vec,
  vec::Vec,
};

use fraktor_stream_kernel_domain::port::PortPhase;
use serde::Deserialize;

use super::{switch_logic, InnerSource, SharedCore, SubDemand, Switch, SwitchStage, SwitchSubSink};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  tests::TestTime,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const MAX_STALE: usize = 2;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  stage: usize,
  up_closed: bool,
  in_pulled: bool,
  gen: u64,
  cur_active: bool,
  sub_avail: bool,
  sub_closed: bool,
  live_subs: usize,
  demand: bool,
  emitted: usize,
  stale_events: usize,
  emitted_stale: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  st: State,
}

type Traces = BTreeMap<String, Vec<Row>>;

#[derive(Default)]
struct Signals {
  // The generation of the most recent non-empty source handed to the stage.
  latest: u64,
  emitted: usize,
  emitted_stale: usize,
  completed: bool,
  failed: bool,
}

struct Sink(Arc<Mutex<Signals>>);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let generation = cx.grab::<u64>(IN)?;
    let mut signals = self.0.lock().unwrap();
    signals.emitted += 1;
    signals.emitted_stale += usize::from(generation != signals.latest);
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

struct Main(Arc<AtomicBool>);

impl OutHandler for Main {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    self.0.store(true, Ordering::SeqCst);
    Ok(())
  }
}

fn pull_state(sub: &SwitchSubSink<u64>) -> Poll<bool> {
  sub.poll_pull(&mut Context::from_waker(Waker::noop()))
}

struct Probe {
  graph: GraphInterpreter,
  core: SharedCore<Switch<u64>>,
  subs: Arc<Mutex<Vec<SwitchSubSink<u64>>>>,
  signals: Arc<Mutex<Signals>>,
  main_cancelled: Arc<AtomicBool>,
  // The spec's `staleEvents`: events a superseded source has in flight and the stage has not
  // received yet, as (index in `subs`, generation of its elements). `staleEventDropped` sends them
  // through that source's real sink, so nothing stale waits in the interpreter between steps.
  stale: VecDeque<(usize, u64)>,
}

impl Probe {
  fn new() -> Self {
    let attrs = Attributes::none();
    let env = MaterializationEnv::empty();
    let core = SharedCore::new(Switch::<u64>::new(), "switch");
    let logic = switch_logic(&core, 0, 1, &CreateContext::new(&attrs, &env));
    Self::with_logic(logic, core)
  }

  fn with_logic(logic: StageLogic, core: SharedCore<Switch<u64>>) -> Self {
    let main_cancelled = Arc::new(AtomicBool::new(false));
    let mut main = StageLogic::new(vec![], vec![0]);
    main.set_out_handler(0, Box::new(Main(main_cancelled.clone())));
    let signals = Arc::new(Mutex::new(Signals::default()));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Sink(signals.clone())));
    let mut graph = GraphInterpreter::new(
      vec![main, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    graph.execute(100);
    Self { graph, core, subs: Arc::new(Mutex::new(Vec::new())), signals, main_cancelled, stale: VecDeque::new() }
  }

  fn current_sub<R>(&self, call: impl FnOnce(&SwitchSubSink<u64>) -> R) -> R {
    call(self.subs.lock().unwrap().last().expect("no inner source"))
  }

  // A switch away from a live source leaves its next element and its completion in flight.
  fn leave_stale_events(&mut self) {
    let subs = self.subs.lock().unwrap();
    let Some(index) = subs.len().checked_sub(1) else {
      return;
    };
    if pull_state(&subs[index]) == Poll::Ready(false) || self.stale.len() == MAX_STALE {
      return;
    }
    drop(subs);
    let generation = self.signals.lock().unwrap().latest;
    self.stale.push_back((index, generation));
  }

  fn push_main(&mut self, source: InnerSource<u64>) {
    self.leave_stale_events();
    self.graph.with_stage_context(0, |cx| cx.push(OUT, source)).unwrap().unwrap();
  }

  fn switch_to_new_source(&mut self) {
    let subs = self.subs.clone();
    let mut signals = self.signals.lock().unwrap();
    signals.latest += 1;
    drop(signals);
    self.push_main(Some(Box::new(move |sub| subs.lock().unwrap().push(sub))));
  }

  fn deliver(&mut self, send: impl FnOnce(&SwitchSubSink<u64>)) {
    self.current_sub(send);
    assert_eq!(self.graph.run_async_inputs(1, 100), 1);
  }

  // The cancelled source has no demand left, so its element is refused at its sink. Its
  // completion reaches the stage, which drops it by generation, or the interpreter discards it
  // once the stage has stopped.
  fn deliver_stale(&mut self) {
    let (index, generation) = self.stale.pop_front().expect("no stale event in flight");
    let subs = self.subs.lock().unwrap();
    assert!(!subs[index].push(generation), "a superseded source kept its demand");
    subs[index].complete();
    drop(subs);
    let stopped = self.graph.stage(1).is_finalized();
    assert_eq!(self.graph.run_async_inputs(1, 100), usize::from(!stopped));
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "init" | "idle" => {},
      | "mainPush" | "bugSwitchKeepsPrevious" | "bugNoRepullAfterSwitch" => self.switch_to_new_source(),
      | "mainPushEmpty" => self.push_main(None),
      | "subPush" => {
        let latest = self.signals.lock().unwrap().latest;
        self.deliver(|sub| assert!(sub.push(latest), "sub-inlet was not pulled"));
      },
      | "subFinish" => self.deliver(SwitchSubSink::complete),
      | "subFail" => self.deliver(|sub| sub.fail(StreamError::from_message("inner failed"))),
      | "downstreamPull" => self.graph.with_stage_context(2, |cx| cx.pull(IN).unwrap()).unwrap(),
      | "mainFinish" | "bugCompleteWithActiveSubstream" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
      },
      | "mainFail" | "bugFailWithoutCancel" => {
        self.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("main failed"))).unwrap();
      },
      | "downstreamCancel" => self.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap(),
      | "staleEventDropped" | "bugEmitStaleElement" | "bugStaleFinishRemovesCurrent" => self.deliver_stale(),
      | _ => panic!("unknown action {action}"),
    }
    self.graph.execute(100);
    assert!(!self.graph.is_suspended());
  }

  fn observe(&self) -> State {
    let (cur_active, sub_avail, sub_closed, generation) = self
      .core
      .run(|switch| {
        let current = switch.current.as_ref();
        Ok((
          current.is_some(),
          current.is_some_and(|current| current.element.is_some()),
          current.is_some_and(|current| current.closed),
          switch.generation,
        ))
      })
      .unwrap();
    let main = self.graph.port_state(0);
    let out = self.graph.port_state(1);
    let signals = self.signals.lock().unwrap();
    let stopped = self.graph.stage(1).is_finalized();
    State {
      stage: if signals.failed {
        2
      } else if signals.completed {
        1
      } else {
        3 * usize::from(stopped && out.in_closed)
      },
      up_closed: main.out_closed && !main.in_failed && !self.main_cancelled.load(Ordering::SeqCst),
      in_pulled: !main.in_closed && !main.out_closed && main.phase == PortPhase::OutReady,
      gen: generation,
      cur_active,
      sub_avail,
      sub_closed,
      live_subs: self.subs.lock().unwrap().iter().filter(|sub| pull_state(sub) != Poll::Ready(false)).count(),
      demand: !out.in_closed && !out.out_closed && out.phase == PortPhase::OutReady,
      emitted: signals.emitted,
      stale_events: self.stale.len(),
      emitted_stale: signals.emitted_stale,
    }
  }
}

// The spec enables `subPush` exactly when the running stage waits on its current source, which
// production expresses as the demand it granted that source.
fn sub_push_enabled(st: &State) -> bool {
  st.stage == 0 && st.cur_active && !st.sub_avail && !st.sub_closed
}

fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut probe = Probe::new();
  for (index, row) in rows.iter().enumerate() {
    probe.drive(&row.action);
    assert!(probe.graph.async_inputs().is_empty(), "a callback is left queued after {}", row.action);
    let actual = probe.observe();
    let pulled = probe.subs.lock().unwrap().last().is_some_and(|sub| pull_state(sub) == Poll::Ready(true));
    if actual != row.st || pulled != sub_push_enabled(&row.st) {
      return Some((index, actual));
    }
  }
  None
}

#[test]
fn replays_switch_map() {
  let traces: Traces = serde_json::from_str(include_str!("../../../../tests/switch_map_traces.json")).unwrap();
  assert_eq!(traces.len(), 7);
  for (name, rows) in traces {
    assert_eq!(replay(&rows), None, "{name}");
  }
}

#[test]
fn rejects_switch_map_defects() {
  let traces: Traces = serde_json::from_str(include_str!("../../../../tests/switch_map_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 6);
  for (name, index) in [
    ("bugSwitchKeepsPrevious", 2),
    ("bugEmitStaleElement", 4),
    ("bugCompleteWithActiveSubstream", 2),
    ("bugFailWithoutCancel", 2),
    ("bugNoRepullAfterSwitch", 1),
    ("bugStaleFinishRemovesCurrent", 3),
  ] {
    let rows = &traces[&format!("{name}Test")];
    let (first, actual) = replay(rows).expect("defect run replayed");
    assert_eq!(first, index, "{name}");
    assert_eq!(rows[first].action, name);
    let mut corrected = rows[first].st.clone();
    match name {
      | "bugSwitchKeepsPrevious" => (corrected.live_subs, corrected.stale_events) = (1, 1),
      | "bugEmitStaleElement" => (corrected.demand, corrected.emitted, corrected.emitted_stale) = (true, 0, 0),
      | "bugCompleteWithActiveSubstream" => corrected.stage = 0,
      | "bugFailWithoutCancel" => (corrected.cur_active, corrected.live_subs) = (false, 0),
      | "bugNoRepullAfterSwitch" => corrected.in_pulled = true,
      | "bugStaleFinishRemovesCurrent" => corrected.cur_active = true,
      | _ => panic!("unknown defect"),
    }
    assert_eq!(actual, corrected, "{name}");
  }
}

struct CountingWaker(AtomicUsize);

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn waiting_source_is_woken_by_the_next_pull_and_sees_its_cancellation() {
  let mut probe = Probe::new();
  probe.drive("mainPush");
  probe.drive("subPush");
  let wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
  let waker = Waker::from(wakes.clone());
  assert_eq!(probe.current_sub(|sub| sub.poll_pull(&mut Context::from_waker(&waker))), Poll::Pending);
  assert!(!probe.current_sub(|sub| sub.push(7)));
  probe.drive("downstreamPull");
  assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
  assert_eq!(probe.current_sub(pull_state), Poll::Ready(true));
  let first = probe.subs.lock().unwrap().remove(0);
  probe.drive("mainPush");
  assert_eq!(pull_state(&first), Poll::Ready(false));
  assert!(!first.push(1));
}

// A source that polls its demand again as soon as it is woken.
struct RepollingSource {
  sub: Mutex<Option<SwitchSubSink<u64>>>,
  polls: Mutex<Vec<Poll<bool>>>,
}

impl Wake for RepollingSource {
  fn wake(self: Arc<Self>) {
    let polled = self.sub.lock().unwrap().as_ref().map(pull_state);
    self.polls.lock().unwrap().extend(polled);
  }
}

#[test]
fn cancelling_a_waiting_source_wakes_it_into_seeing_the_cancellation() {
  let stops: [fn(&mut Probe); 3] =
    [|probe| probe.drive("mainPush"), |probe| probe.drive("downstreamCancel"), |probe| probe.graph.finish()];
  for stop in stops {
    let mut probe = Probe::new();
    probe.drive("mainPush");
    probe.drive("subPush");
    let source = Arc::new(RepollingSource {
      sub: Mutex::new(Some(probe.subs.lock().unwrap().remove(0))),
      polls: Mutex::new(Vec::new()),
    });
    let waker = Waker::from(source.clone());
    let parked = source.sub.lock().unwrap().as_ref().map(|sub| sub.poll_pull(&mut Context::from_waker(&waker)));
    assert_eq!(parked, Some(Poll::Pending));
    stop(&mut probe);
    assert_eq!(*source.polls.lock().unwrap(), [Poll::Ready(false)]);
  }
}

#[test]
fn stage_built_through_flow_stage_emits_only_the_latest_source_and_completes_after_it() {
  let attrs = Attributes::none();
  let env = MaterializationEnv::empty();
  let (logic, _) =
    SwitchStage::<u64>::new().create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
  let mut probe = Probe::with_logic(logic, SharedCore::new(Switch::new(), "unobserved"));
  for action in [
    "init",
    "mainPush",
    "subPush",
    "mainPush",
    "staleEventDropped",
    "downstreamPull",
    "subPush",
    "mainFinish",
    "subFinish",
  ] {
    probe.drive(action);
  }
  let state = probe.observe();
  assert_eq!((state.stage, state.emitted, state.emitted_stale, state.live_subs), (1, 1, 0, 0));
}

// `mainPush`, `mainPush`, `subPush`, `staleEventDropped`: a valid `switch_map.qnt` order that
// none of its runs takes, with each state as the spec computes it.
#[test]
fn stale_events_left_behind_a_later_push_are_still_dropped() {
  let init = State {
    stage: 0,
    up_closed: false,
    in_pulled: true,
    gen: 0,
    cur_active: false,
    sub_avail: false,
    sub_closed: false,
    live_subs: 0,
    demand: false,
    emitted: 0,
    stale_events: 0,
    emitted_stale: 0,
  };
  let first = State { gen: 1, cur_active: true, live_subs: 1, ..init.clone() };
  let second = State { gen: 2, stale_events: 1, ..first.clone() };
  let pushed = State { sub_avail: true, ..second.clone() };
  let dropped = State { stale_events: 0, ..pushed.clone() };
  let rows: Vec<Row> =
    [("init", init), ("mainPush", first), ("mainPush", second), ("subPush", pushed), ("staleEventDropped", dropped)]
      .into_iter()
      .map(|(action, st)| Row { action: String::from(action), st })
      .collect();
  assert_eq!(replay(&rows), None);
}

#[test]
fn element_in_flight_when_its_source_is_superseded_is_dropped() {
  let mut probe = Probe::new();
  for action in ["init", "mainPush", "downstreamPull"] {
    probe.drive(action);
  }
  assert!(probe.current_sub(|sub| sub.push(1)));
  probe.drive("mainPush");
  assert_eq!(probe.graph.run_async_inputs(1, 100), 1);
  let state = probe.observe();
  assert_eq!((state.emitted, state.emitted_stale, state.demand, state.cur_active), (0, 0, true, true));
}

#[test]
fn failure_after_completion_keeps_the_waiting_element() {
  let mut probe = Probe::new();
  for action in ["init", "mainPush", "subPush", "subFinish"] {
    probe.drive(action);
  }
  probe.current_sub(|sub| sub.fail(StreamError::from_message("late failure")));
  assert_eq!(probe.graph.run_async_inputs(1, 100), 1);
  let state = probe.observe();
  assert_eq!((state.stage, state.sub_avail, state.sub_closed), (0, true, true));
  probe.drive("downstreamPull");
  let state = probe.observe();
  assert_eq!((state.stage, state.emitted, state.cur_active), (0, 1, false));
}

#[test]
fn cancellation_wins_over_a_pending_pull() {
  let mut probe = Probe::new();
  probe.drive("init");
  probe.drive("mainPush");
  assert_eq!(probe.current_sub(pull_state), Poll::Ready(true));
  let waiting =
    probe.core.run(|switch| Ok(switch.current.as_ref().map(|current| current.demand.with(SubDemand::cancel))));
  assert!(matches!(waiting, Ok(Some(None))));
  assert!(!probe.current_sub(|sub| sub.push(1)));
  assert_eq!(probe.current_sub(pull_state), Poll::Ready(false));
}

fn noop_raw_waker(_: *const ()) -> RawWaker {
  RawWaker::new(ptr::null(), &NOOP_VTABLE)
}

fn ignore_raw_waker(_: *const ()) {}

static NOOP_VTABLE: RawWakerVTable =
  RawWakerVTable::new(noop_raw_waker, ignore_raw_waker, ignore_raw_waker, ignore_raw_waker);

// Cloning this waker polls the source it belongs to again, as a waker that checks its source
// before parking may do.
fn repolling_clone(data: *const ()) -> RawWaker {
  // SAFETY: `data` is the `SwitchSubSink` the polling thread keeps alive while it polls.
  let sub = unsafe { &*data.cast::<SwitchSubSink<u64>>() };
  assert_eq!(pull_state(sub), Poll::Pending);
  noop_raw_waker(data)
}

static REPOLLING_VTABLE: RawWakerVTable =
  RawWakerVTable::new(repolling_clone, ignore_raw_waker, ignore_raw_waker, ignore_raw_waker);

#[test]
fn waker_that_polls_its_source_while_cloned_does_not_deadlock() {
  let mut probe = Probe::new();
  for action in ["init", "mainPush", "subPush"] {
    probe.drive(action);
  }
  let sub = Arc::new(probe.subs.lock().unwrap().remove(0));
  let (sent, received) = mpsc::channel();
  thread::spawn(move || {
    // SAFETY: the vtable never frees `data`, and `sub` outlives the waker built from it.
    let waker = unsafe { Waker::from_raw(RawWaker::new(Arc::as_ptr(&sub).cast(), &REPOLLING_VTABLE)) };
    sent.send(sub.poll_pull(&mut Context::from_waker(&waker))).unwrap();
  });
  let polled = received.recv_timeout(TestTime::dilated(Duration::from_secs(5)));
  if polled.is_err() {
    // A deadlocked poll holds the demand lock for good, so dropping the stage would spin as well.
    mem::forget(probe);
  }
  assert_eq!(polled, Ok(Poll::Pending));
}
