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

//! Replays `crates/stream/kernel/specs/interface/substream_flatten_concat_contract.qnt` on
//! `FlattenStage` through real [`SubSink`] inner graphs and through real sources that show what they have.

extern crate fraktor_actor;

use std::{
  collections::VecDeque,
  iter,
  num::NonZeroUsize,
  path::Path,
  result,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, Weak,
  },
};

use fraktor_stream_domain::port::PortPhase;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::StreamError,
  graph_ops::GraphFragment,
  interpreter::{Connection, GraphInterpreter},
  operators::{
    flatten::{FlattenInput, FlattenStage, FlattenSubSource, PresentedInner},
    value_presented::IterableSource,
    FlowStage, SinkStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  substream::sink::SubSink,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::replay::{agreed_actions, assert_every_divergence, Divergence, LoggedDriver, SharedLog, SEED};

const SPEC: &str = "specs/interface/substream_flatten_concat_contract.qnt";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
type Item = result::Result<Option<Option<usize>>, StreamError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Mode {
  Merge,
  Concat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Slot {
  Free,
  Runs,
  Pending,
  Ended,
  FailedInside,
  ShowsOne,
  ShowsTwo,
}

/// The state of the spec: what the ports of the stage, the inner sources, and the receiver show. The fields that
/// record a broken rule come from what they saw ([`Turns`]).
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  mode: Mode,
  slot0: Slot,
  slot1: Slot,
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
  head_promoted: bool,
  ended_left_early: bool,
  head_held: bool,
  tail_held: bool,
  tail_first: bool,
  served_out_of_turn: bool,
  emitted_after_fail: bool,
  attached_count: i64,
  ran_count: i64,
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
struct InnerState {
  items: VecDeque<Item>,
  requested: bool,
  asked: usize,
  pushed: usize,
  cancelled: bool,
  cancel_cause: Option<StreamError>,
  closed: bool,
  failed: bool,
}

struct InnerOut(Arc<Mutex<InnerState>>);

impl OutHandler for InnerOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    let mut st = self.0.lock().unwrap();
    st.asked += 1;
    st.requested = true;
    drain_inner_out(&mut st, cx)
  }

  fn on_downstream_finish(
    &mut self,
    _: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> result::Result<(), StreamError> {
    let mut st = self.0.lock().unwrap();
    st.cancelled = true;
    st.cancel_cause = cause;
    st.closed = true;
    st.requested = false;
    Ok(())
  }
}

fn drain_inner_out(st: &mut InnerState, cx: &mut StageContext<'_>) -> result::Result<(), StreamError> {
  while let Some(front) = st.items.front() {
    match front {
      | Ok(Some(_)) => {
        if !cx.is_available_out(OUT) {
          break;
        }
        let Some(Ok(Some(val))) = st.items.pop_front() else {
          break;
        };
        st.requested = false;
        cx.push(OUT, val).map_err(StreamError::from_protocol)?;
        st.pushed += 1;
      },
      | Ok(None) => {
        drop(st.items.pop_front());
        st.closed = true;
        st.requested = false;
        cx.complete(OUT);
        break;
      },
      | Err(_) => {
        let Some(Err(err)) = st.items.pop_front() else {
          break;
        };
        st.closed = true;
        st.requested = false;
        cx.fail(OUT, err);
        break;
      },
    }
  }
  Ok(())
}

/// An inner source as the stage gets it. The spec does not count the stand-in of a future that is not there yet,
/// because Pekko waits for it without running it.
enum Given {
  Runs {
    source: FlattenSubSource<Option<usize>>,
    counted: bool,
  },
  /// The stage holds the token as long as it holds the elements, so the token shows whether a slot is free again.
  Shows {
    source: Box<Source<Option<usize>>>,
    token: Arc<()>,
  },
}

struct Inner {
  given: Given,
  /// How many sources the stage has run.
  ran: Arc<AtomicUsize>,
}

/// Hides how many elements there are, so that the stage has to look for the next one to find the end. The elements
/// carry the token.
fn without_length(presented: PresentedInner<Option<usize>>, token: Arc<()>) -> PresentedInner<Option<usize>> {
  match presented {
    | PresentedInner::Elements(mut elements) => PresentedInner::Elements(Box::new(iter::from_fn(move || {
      let _held = &token;
      elements.next()
    }))),
    | other => other,
  }
}

impl FlattenInput<Option<usize>> for Inner {
  fn value_presented(&self) -> Option<PresentedInner<Option<usize>>> {
    match &self.given {
      | Given::Runs { source, .. } => source.value_presented(),
      | Given::Shows { source, token } => {
        source.value_presented().map(|presented| without_length(presented, token.clone()))
      },
    }
  }

  fn run_into(
    self,
    sink: SubSink<Option<usize>>,
    cx: &StageContext<'_>,
    attributes: &Attributes,
  ) -> result::Result<(), StreamError> {
    match self.given {
      | Given::Runs { source, counted } => {
        self.ran.fetch_add(usize::from(counted), Ordering::SeqCst);
        source.run_into(sink, cx, attributes)
      },
      | Given::Shows { source, .. } => {
        self.ran.fetch_add(1, Ordering::SeqCst);
        source.run_into(sink, cx, attributes)
      },
    }
  }
}

struct InnerSource {
  kind: Slot,
  state: Arc<Mutex<InnerState>>,
  graph: Arc<Mutex<Option<GraphInterpreter>>>,
  active: bool,
  /// How many elements it shows, if it is read and not run.
  shows: usize,
  /// What the stage holds of a source that it reads ([`Given::Shows`]).
  held: Option<Weak<()>>,
  /// Whether another source was before it when it came.
  waited: bool,
}

impl InnerSource {
  /// Notes that a source is over and has left. Of a source that is read, the token shows that itself.
  fn leave(&mut self) {
    self.active &= self.held.is_some();
  }

  fn pump(&self) {
    let mut guard = self.graph.lock().unwrap();
    if let Some(graph) = guard.as_mut() {
      let _ = graph.run_async_inputs(16, 100);
      graph.execute(100);
    }
  }

  fn push_items(&self, items: impl IntoIterator<Item = Item>) {
    let items: Vec<Item> = items.into_iter().collect();
    let mut state = self.state.lock().unwrap();
    state.failed |= items.iter().any(result::Result::is_err);
    state.items.extend(items);
    drop(state);
    let mut guard = self.graph.lock().unwrap();
    if let Some(graph) = guard.as_mut() {
      let _ = graph.run_async_inputs(16, 100);
      let state = self.state.clone();
      let _ = graph.with_stage_context(0, |cx| {
        let mut st = state.lock().unwrap();
        let _ = drain_inner_out(&mut st, cx);
      });
      graph.execute(100);
    }
  }

  fn is_cancelled(&self) -> bool {
    self.state.lock().unwrap().cancelled
  }

  fn cancel_cause(&self) -> Option<StreamError> {
    self.state.lock().unwrap().cancel_cause.clone()
  }
}

/// In which order elements came and went, and which rule about it the stage has broken.
#[derive(Default)]
struct Turns {
  /// The sources whose element waits, in the order in which the elements arrived.
  arrivals: Vec<usize>,
  overtakes: usize,
  served_out_of_turn: bool,
  emitted_after_fail: bool,
  ended_left_early: bool,
}

struct Probe {
  graph: GraphInterpreter,
  sources: Vec<InnerSource>,
  signals: Arc<Mutex<Signals>>,
  ordered: bool,
  turns: Turns,
  attached: usize,
  ran: Arc<AtomicUsize>,
}

impl Probe {
  fn new(ordered: bool, limit: usize) -> Self {
    let width = NonZeroUsize::new(limit).unwrap();
    let stage = if ordered { FlattenStage::<Option<usize>, Inner>::concat(width) } else { FlattenStage::merge(width) };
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
    Self { graph, sources: vec![], signals, ordered, turns: Turns::default(), attached: 0, ran: Arc::default() }
  }

  fn pump_all(&mut self) {
    for _ in 0..8 {
      let mut progressed = false;
      for src in &self.sources {
        let mut guard = src.graph.lock().unwrap();
        if let Some(g) = guard.as_mut() {
          let n = g.run_async_inputs(16, 100);
          let s = g.execute(100);
          progressed |= n > 0 || s > 0;
        }
      }
      let n = self.graph.run_async_inputs(16, 100);
      let s = self.graph.execute(100);
      progressed |= n > 0 || s > 0;
      if !progressed {
        break;
      }
    }
    // Reap active status for sources that completed/cancelled and left the stage.
    let output = self.graph.port_state(1);
    let stage_done = output.in_closed || self.signals.lock().unwrap().completed || self.signals.lock().unwrap().failed;
    if stage_done {
      for src in &mut self.sources {
        src.active = false;
      }
    }
    // What a source still shows is what the receiver has not got of it. It has its slot until the stage drops it.
    for id in 0..self.sources.len() {
      if let Some(held) = self.sources[id].held.as_ref().map(Weak::strong_count) {
        if held == 0 {
          self.sources[id].active = false;
          continue;
        }
        self.sources[id].kind = match self.sources[id].shows - self.emitted(id) {
          | 0 => Slot::Ended,
          | 1 => Slot::ShowsOne,
          | _ => Slot::ShowsTwo,
        };
      }
    }
  }

  fn attach(&mut self, kind: Slot) -> bool {
    self.attach_with(kind, [])
  }

  /// Hands a source to the stage that shows `shows` elements, which are its number in the probe, or something else.
  fn show(&mut self, shows: usize, source: Option<Source<Option<usize>>>) {
    let id = self.sources.len();
    let waited = !self.active().is_empty();
    let source = source.unwrap_or_else(|| Source::from_vec(vec![Some(id); shows]));
    let token = Arc::new(());
    let held = Some(Arc::downgrade(&token));
    let given = Inner { given: Given::Shows { source: Box::new(source), token }, ran: self.ran.clone() };
    self.graph.with_stage_context(0, |cx| cx.push(OUT, given)).unwrap().expect("a source that the stage wants");
    self.sources.push(InnerSource {
      kind: Slot::ShowsOne,
      state: Arc::default(),
      graph: Arc::default(),
      active: true,
      shows,
      held,
      waited,
    });
    self.pump_all();
  }

  fn show_failure(&mut self) {
    let waited = !self.active().is_empty();
    self.show(0, Some(Source::failed(StreamError::from_message("inner failed"))));
    if !self.signals.lock().unwrap().failed {
      let kind = Slot::FailedInside;
      self.sources.push(InnerSource {
        kind,
        state: Arc::default(),
        graph: Arc::default(),
        active: true,
        shows: 0,
        held: None,
        waited,
      });
    }
  }

  fn emitted(&self, id: usize) -> usize {
    self.signals.lock().unwrap().values.iter().filter(|value| **value == Some(id)).count()
  }

  /// Attaches a real `SubSink`-wired inner source that already holds `items`.
  fn attach_with(&mut self, kind: Slot, items: impl IntoIterator<Item = Item>) -> bool {
    let state = Arc::new(Mutex::new(InnerState { items: items.into_iter().collect(), ..InnerState::default() }));
    let graph_slot: Arc<Mutex<Option<GraphInterpreter>>> = Arc::new(Mutex::new(None));
    let state_for_binder = state.clone();
    let graph_for_binder = graph_slot.clone();
    let binder: FlattenSubSource<Option<usize>> = Box::new(move |sub_sink: SubSink<Option<usize>>| {
      let attrs = Attributes::none();
      let env = MaterializationEnv::empty();
      let (sink_logic, _) = sub_sink.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env))?;
      let mut src_logic = StageLogic::new(vec![], vec![0]);
      src_logic.set_out_handler(0, Box::new(InnerOut(state_for_binder.clone())));
      let mut inner_graph =
        GraphInterpreter::new(vec![src_logic, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
      inner_graph.init();
      let st_ref = state_for_binder.clone();
      let _ = inner_graph.with_stage_context(0, |cx| {
        let mut st = st_ref.lock().unwrap();
        let _ = drain_inner_out(&mut st, cx);
      });
      inner_graph.execute(100);
      *graph_for_binder.lock().unwrap() = Some(inner_graph);
      Ok(())
    });
    let counted = kind == Slot::Runs;
    let given = Inner { given: Given::Runs { source: binder, counted }, ran: self.ran.clone() };
    let waited = !self.active().is_empty();
    let accepted = self.graph.with_stage_context(0, |cx| cx.push(OUT, given)).unwrap().is_ok();
    if accepted {
      self.attached += usize::from(counted);
      self.sources.push(InnerSource { kind, state, graph: graph_slot, active: true, shows: 0, held: None, waited });
    }
    self.pump_all();
    accepted
  }

  fn pulls_outer(&self) -> bool {
    let outer = self.graph.port_state(0);
    !outer.out_closed && outer.phase == PortPhase::OutReady
  }

  fn active(&self) -> Vec<usize> {
    self.sources.iter().enumerate().filter_map(|(i, s)| s.active.then_some(i)).collect()
  }

  fn emit_and_end(&mut self, id: usize, value: bool) {
    if value {
      self.sources[id].push_items([Ok(Some(Some(id))), Ok(None)]);
    } else {
      self.sources[id].push_items([Ok(None)]);
    }
    self.pump_all();
    // In FlattenConcat, a waiting source stays in the queue; only the head leaves when it ends
    // without holding an element.
    let active = self.active();
    let is_head = active.first().copied() == Some(id);
    if !self.ordered || is_head {
      self.sources[id].active = false;
    }
  }

  fn request(&mut self) {
    let before = self.active();
    self.signals.lock().unwrap().demand = true;
    self.graph.with_stage_context(2, |cx| cx.pull(IN).unwrap()).unwrap();
    self.pump_all();
    // The sources that were over and had no other one before them have left. One behind a source that
    // gave its last element just now waits for the next request.
    for id in before {
      if matches!(self.sources[id].kind, Slot::Ended | Slot::FailedInside) {
        self.sources[id].leave();
      } else {
        break;
      }
    }
  }

  /// Whether an element of this source is ready: the source pushed more than downstream got. What a source shows
  /// is ready from the start, and the spec says so of a merge, where such a source stands in the queue.
  fn is_held(&self, id: usize) -> bool {
    match self.sources[id].kind {
      | Slot::ShowsOne | Slot::ShowsTwo => !self.ordered,
      | _ => self.sources[id].state.lock().unwrap().pushed > self.emitted(id),
    }
  }

  fn stop(&mut self, fail: bool) {
    let active = self.active();
    if !fail {
      self.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
    } else if self.graph.port_state(0).out_closed {
      self.sources[active[0]].push_items([Err(StreamError::from_message("inner failed"))]);
    } else {
      self.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("outer failed"))).unwrap();
    }
    self.pump_all();
  }

  fn emitter(&self) -> usize {
    let active = self.active();
    let running = |id: &&usize| self.sources[**id].kind == Slot::Runs;
    if self.ordered {
      active[0]
    } else {
      active.iter().find(running).copied().unwrap_or(active[0])
    }
  }

  fn asked(&self) -> Vec<usize> {
    self.sources.iter().map(|source| source.state.lock().unwrap().asked).collect()
  }

  fn drive(&mut self, action: &str) {
    let before = self.active();
    let count = self.signals.lock().unwrap().values.len();
    match action {
      | "SelectConcatOrderMode" => *self = Self::new(true, 2),
      | "DownstreamPull"
      | "BugMergeServesTheFirstSlot"
      | "BugMergeDrainsAShownSource"
      | "BugConcatSkipsAnEmptyIterable" => self.request(),
      | "AttachSubSinkSource" | "BugConcatAsksWaitingSource" => assert!(self.attach(Slot::Runs)),
      | "AddPendingFutureSource" => assert!(self.attach(Slot::Pending)),
      | "AddEmptySource" => self.show(0, Some(Source::empty())),
      | "AddWrappedEmptySource" => self.show(0, Some(Source::empty().named("wrapped"))),
      | "AddSingleSource" | "BugShownSourceRuns" | "BugEmittedSingleKeepsItsSlot" => self.show(1, None),
      | "AddIterableSource" => self.show(2, None),
      | "AddEmptyIterableSource" => {
        let empty = GraphFragment::from_stage(IterableSource::new(vec![]));
        self.show(0, Some(Source::from_graph(empty)));
      },
      | "AddFailedSource" | "BugMergeQueuesAShownFailure" | "BugConcatFailsForAShownFailureBehindAnother" => {
        self.show_failure();
      },
      | "InflightFutureSuccessNullCompletesSlot" | "BugPushNullOnFutureNull" => {
        let waits = |id: &&usize| self.sources[**id].kind == Slot::Pending && !self.is_held(**id);
        let pending = before.iter().find(waits);
        let id = *pending.expect("a pending future");
        self.emit_and_end(id, false);
        // If head ended and downstream had demand, any ENDED follower was also drained.
        if self.ordered && self.signals.lock().unwrap().demand {
          for next in self.active() {
            if self.sources[next].kind == Slot::Ended {
              self.sources[next].leave();
            } else {
              break;
            }
          }
        }
      },
      | "EmitFromActiveSource" | "BugConcatReleasesEndedSourceEarly" | "BugConcatForgetsPromotedSource" => {
        let id = self.emitter();
        self.emit_and_end(id, true);
      },
      | "EmitAndKeepSource" | "BugConcatReadsAhead" | "BugReentrantDoublePush" => {
        let id = self.emitter();
        self.sources[id].push_items([Ok(Some(Some(id)))]);
        self.pump_all();
      },
      | "HeadHoldsElement" => {
        let id = before[0];
        self.sources[id].push_items([Ok(Some(Some(id)))]);
        self.pump_all();
      },
      | "TailHoldsElement" => {
        let id = before[1];
        self.sources[id].push_items([Ok(Some(Some(id)))]);
        self.pump_all();
      },
      | "HeadFailsWhileHoldingElement" | "BugFailAfterEmittingHeldElement" => {
        let id = before[0];
        self.sources[id].push_items([Err(StreamError::from_message("inner failed while holding"))]);
        self.pump_all();
      },
      | "WaitingSourceFails" | "BugConcatFailsForWaitingSource" => {
        self.sources[before[1]].push_items([Err(StreamError::from_message("inner failed"))]);
        self.pump_all();
        self.sources[before[1]].kind = Slot::FailedInside;
      },
      | "WaitingSourceEnds" => {
        self.sources[before[1]].push_items([Ok(None)]);
        self.pump_all();
        self.sources[before[1]].kind = Slot::Ended;
      },
      | "BugConcatEmitsOutOfOrder" => {
        self.sources[before[1]].push_items([Ok(Some(Some(before[1]))), Ok(None)]);
        self.pump_all();
      },
      | "BugExceedCapacity" => assert!(!self.attach(Slot::Runs)),
      | "OnUpstreamFinish" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
        self.pump_all();
      },
      | "StopOrFailCancelsAllInflight" => self.stop(true),
      | "DropQueuedInflightOnCancel" | "BugStopLeaksInflight" => self.stop(false),
      | "Idle" => self.pump_all(),
      | _ => panic!("the driver does not know the action `{action}`"),
    }
    assert!(!self.graph.is_suspended());
    let given: Vec<usize> = self.signals.lock().unwrap().values[count..].iter().copied().flatten().collect();
    self.note_turns(&before, &given);
    if !matches!(action, "StopOrFailCancelsAllInflight" | "DropQueuedInflightOnCancel" | "BugStopLeaksInflight") {
      self.note_early_end(&before);
    }
  }

  /// Compares the elements that the receiver got in a step with the order of the sources and of the arrivals.
  fn note_turns(&mut self, before: &[usize], given: &[usize]) {
    for id in given {
      let passed = before.iter().any(|earlier| earlier < id && self.sources[*earlier].active);
      let turns = &mut self.turns;
      turns.overtakes += usize::from(self.ordered && passed);
      turns.served_out_of_turn |= !self.ordered && turns.arrivals.first().is_some_and(|first| first != id);
      turns.emitted_after_fail |= self.sources[*id].state.lock().unwrap().failed;
      turns.arrivals.retain(|waiting| waiting != id);
    }
    let held: Vec<usize> = self.active().into_iter().filter(|id| self.is_held(*id)).collect();
    self.turns.arrivals.retain(|id| held.contains(id));
    let arrived = held.into_iter().filter(|id| !self.turns.arrivals.contains(id)).collect::<Vec<_>>();
    self.turns.arrivals.extend(arrived);
  }

  /// Notes a concatenation that is over for a source behind the head, although the head has more to say or the
  /// receiver wants nothing.
  fn note_early_end(&mut self, before: &[usize]) {
    let signals = self.signals.lock().unwrap();
    let (over, demand) = (signals.completed || signals.failed, signals.demand);
    drop(signals);
    let Some((head, behind)) = before.split_first() else {
      return;
    };
    let state = self.sources[*head].state.lock().unwrap();
    let (failed, cancelled) = (state.failed, state.cancelled);
    drop(state);
    let goes_on = cancelled || self.sources[*head].shows > self.emitted(*head);
    let waits = behind.iter().any(|id| matches!(self.sources[*id].kind, Slot::Ended | Slot::FailedInside));
    self.turns.ended_left_early |= self.ordered && over && !failed && (goes_on || waits && !demand);
  }

  /// Whether the head of a concatenation stood behind another source and has given no element yet.
  fn head_promoted(&self) -> bool {
    let Some(head) = self.active().first().copied() else {
      return false;
    };
    let source = &self.sources[head];
    self.ordered && source.waited && source.state.lock().unwrap().pushed == 0 && self.emitted(head) == 0
  }
}

struct FlattenDriver(Probe);

impl ReplayDriver for FlattenDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => self.0 = Probe::new(false, 2),
      | action => self.0.drive(action),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let probe = &self.0;
    let ids = probe.active();
    let slot = |i: usize| ids.get(i).map_or(Slot::Free, |id| probe.sources[*id].kind);
    let requested = |i: usize| ids.get(i).is_some_and(|id| probe.sources[*id].state.lock().unwrap().requested);
    let held = |i: usize| ids.get(i).is_some_and(|id| probe.is_held(*id));
    let (head_held, tail_held) = (held(0), held(1));
    let head_promoted = probe.head_promoted();
    let outer = probe.graph.port_state(0);
    let output = probe.graph.port_state(1);
    let signals = probe.signals.lock().unwrap();
    let cancelled = output.in_closed && !signals.completed && !signals.failed;
    Ok(Observed {
      mode: if probe.ordered { Mode::Concat } else { Mode::Merge },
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
      out_of_order_emit_count: i64::try_from(probe.turns.overtakes)?,
      null_push_count: i64::try_from(signals.values.iter().filter(|value| value.is_none()).count())?,
      push_without_demand_count: i64::try_from(signals.unsolicited)?,
      requested0: requested(0),
      requested1: requested(1),
      head_promoted,
      ended_left_early: probe.turns.ended_left_early,
      head_held,
      tail_held,
      tail_first: tail_held && probe.turns.arrivals.first() == ids.get(1),
      served_out_of_turn: probe.turns.served_out_of_turn,
      emitted_after_fail: probe.turns.emitted_after_fail,
      attached_count: i64::try_from(probe.attached)?,
      ran_count: i64::try_from(probe.ran.load(Ordering::SeqCst))?,
    })
  }
}

impl Driver for FlattenDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<FlattenDriver> for Observed {
  fn from_driver(driver: &FlattenDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the named run of the spec using `FRAKTOR_MBT_MODE`.
fn replay_run(run: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(FlattenDriver(Probe::new(false, 2)), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("substream_flatten_concat_contract/{run}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = TestRunner {
        test_name: run.into(),
        gen_config: TestConfig {
          spec: SPEC.into(),
          main: None,
          test: run.into(),
          max_samples: Some(1),
          seed: SEED.into(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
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
    "flattenConcatHeadFailsWhileHoldingElementTest",
    "flattenMergeEmitsInArrivalOrderTest",
    "flattenReadsShownSourcesTest",
    "flattenMergeRotatesShownSourcesTest",
    "flattenConcatDrainsShownSourcesTest",
    "flattenMergeMixesShownAndRunningSourcesTest",
    "flattenMergeGivesBackTheSlotOfAnEmittedSingleTest",
    "flattenMergeDropsAnEmptyIterableTest",
    "flattenConcatKeepsAnEmptyIterableUntilTheNextRequestTest",
    "flattenConcatAsksTheSourceBehindAShownOneTest",
    "flattenMergeFailsAtOnceForAShownFailureTest",
    "flattenConcatQueuesAShownFailureTest",
    "flattenConcatShownFailureBehindANullFutureTest",
    "flattenConcatShownElementBehindANullFutureTest",
    "flattenConcatFailsAtOnceForTheOnlySourceTest",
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
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), "substream_flatten_concat_contract/init", driver)
    },
    | ReplayMode::Live => {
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
      run_test(driver, config)
    },
  };
  let expected = [
    "AddEmptyIterableSource",
    "AddEmptySource",
    "AddFailedSource",
    "AddIterableSource",
    "AddPendingFutureSource",
    "AddSingleSource",
    "AddWrappedEmptySource",
    "AttachSubSinkSource",
    "DownstreamPull",
    "DropQueuedInflightOnCancel",
    "EmitAndKeepSource",
    "EmitFromActiveSource",
    "HeadFailsWhileHoldingElement",
    "HeadHoldsElement",
    "Idle",
    "InflightFutureSuccessNullCompletesSlot",
    "Init",
    "OnUpstreamFinish",
    "SelectConcatOrderMode",
    "StopOrFailCancelsAllInflight",
    "TailHoldsElement",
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
    ("BugReentrantDoublePush", &["emittedCount", "headHeld", "pushWithoutDemandCount", "requested0"]),
    ("BugConcatReadsAhead", &["requested0"]),
    ("BugConcatAsksWaitingSource", &["requested1"]),
    ("BugConcatReleasesEndedSourceEarly", &["endedLeftEarly", "headPromoted", "slot0"]),
    (
      "BugConcatFailsForWaitingSource",
      &["downstreamAvailable", "endedLeftEarly", "requested0", "slot0", "slot1", "stageFailed", "upstreamClosed"],
    ),
    ("BugConcatForgetsPromotedSource", &["requested0"]),
    ("BugFailAfterEmittingHeldElement", &["emittedAfterFail", "emittedCount"]),
    (
      "BugMergeServesTheFirstSlot",
      &["headHeld", "requested0", "requested1", "servedOutOfTurn", "tailFirst", "tailHeld"],
    ),
    ("BugShownSourceRuns", &["ranCount"]),
    ("BugEmittedSingleKeepsItsSlot", &["slot1", "upstreamPulled"]),
    (
      "BugMergeQueuesAShownFailure",
      &["downstreamAvailable", "requested0", "slot0", "slot1", "stageFailed", "upstreamClosed"],
    ),
    (
      "BugConcatFailsForAShownFailureBehindAnother",
      &["downstreamAvailable", "endedLeftEarly", "requested0", "slot0", "slot1", "stageFailed", "upstreamClosed"],
    ),
    ("BugMergeDrainsAShownSource", &["servedOutOfTurn", "slot0", "slot1", "tailHeld", "upstreamPulled"]),
    ("BugConcatSkipsAnEmptyIterable", &["endedLeftEarly", "headPromoted", "slot0", "stageCompleted"]),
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
    assert!(p.attach(Slot::Runs));
    assert!(!p.attach(Slot::Runs));
    p.sources[0].push_items([Ok(Some(Some(10))), Ok(Some(Some(11))), Ok(None)]);
    p.pump_all();
    assert_eq!(p.signals.lock().unwrap().values, [Some(10)]);
    assert!(!p.pulls_outer());
    p.request();
    assert_eq!(p.signals.lock().unwrap().values, [Some(10), Some(11)]);
    assert!(p.pulls_outer());
  }
}

#[test]
fn only_merge_allows_the_second_ready_source_to_pass_the_first() {
  for ordered in [true, false] {
    let mut p = Probe::new(ordered, 2);
    p.request();
    assert!(p.attach(Slot::Pending));
    assert!(p.attach(Slot::Runs));
    p.emit_and_end(1, true);
    assert_eq!(p.signals.lock().unwrap().values.len(), usize::from(!ordered));
    p.emit_and_end(0, true);
    assert_eq!(p.signals.lock().unwrap().values, [Some(if ordered { 0 } else { 1 })]);
    p.request();
    assert_eq!(p.signals.lock().unwrap().values, if ordered { [Some(0), Some(1)] } else { [Some(1), Some(0)] });
  }
}

#[test]
fn inner_source_failing_while_holding_element_fails_stage_at_once_without_emitting() {
  for ordered in [true, false] {
    let mut p = Probe::new(ordered, 2);
    p.request();
    assert!(p.attach(Slot::Runs));
    assert!(p.attach(Slot::Runs));
    // First source emits its element and ends, promoting second source (or in merge, second is already pulled).
    p.emit_and_end(0, true);
    assert_eq!(p.signals.lock().unwrap().values, [Some(0)]);
    // Second source delivers an element while downstream has no demand, then immediately fails.
    p.sources[1].push_items([Ok(Some(Some(1))), Err(StreamError::from_message("inner boom"))]);
    p.pump_all();
    let signals = p.signals.lock().unwrap();
    assert!(signals.failed, "ordered={ordered}: stage must fail at once while holding element");
    assert_eq!(signals.values, [Some(0)], "ordered={ordered}: held element must not be emitted");
  }
}

#[test]
fn downstream_cancel_and_outer_failure_cancel_inner_sources_with_cause() {
  // Downstream cancellation propagates the exact cause to every inflight inner source.
  for ordered in [true, false] {
    let mut p = Probe::new(ordered, 2);
    p.request();
    assert!(p.attach(Slot::Runs));
    assert!(p.attach(Slot::Runs));
    p.graph
      .with_stage_context(2, |cx| cx.cancel(IN, Some(StreamError::from_message("custom downstream cause"))))
      .unwrap();
    p.pump_all();
    for (idx, src) in p.sources.iter().enumerate() {
      src.pump();
      assert!(src.is_cancelled(), "ordered={ordered}, idx={idx}: inner source must be cancelled");
      let cause = src.cancel_cause().expect("cancel cause must be delivered");
      assert!(cause.to_string().contains("custom downstream cause"), "unexpected cause: {cause}");
    }
  }

  // A failure of the outer source or of an inner one is the cause that the other sources get
  // (`failStage`, `GraphStage.scala:957-1000`).
  for ordered in [true, false] {
    for inner_fails in [true, false] {
      let mut p = Probe::new(ordered, 2);
      p.request();
      assert!(p.attach(Slot::Runs));
      assert!(p.attach(Slot::Runs));
      if inner_fails {
        p.sources[0].push_items([Err(StreamError::from_message("boom"))]);
      } else {
        p.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("boom"))).unwrap();
      }
      p.pump_all();
      for (idx, src) in p.sources.iter().enumerate().skip(usize::from(inner_fails)) {
        src.pump();
        let cause = src.cancel_cause().expect("cancel cause must be delivered");
        assert_eq!(cause.to_string(), "boom", "ordered={ordered}, inner_fails={inner_fails}, idx={idx}");
      }
    }
  }
}

/// The queue of `FlattenMerge` holds the sources in the order in which their elements arrived
/// (`StreamOfStreams.scala:89-93,216-224`), so a fast first source does not starve the second one.
#[test]
fn a_merge_serves_its_sources_in_the_order_of_their_elements() {
  let endless = |id: usize| (0..100).map(move |_| Ok(Some(Some(id))));
  let mut p = Probe::new(false, 2);
  p.request();
  assert!(p.attach_with(Slot::Runs, endless(0)));
  assert!(p.attach_with(Slot::Runs, endless(1)));
  for _ in 0..5 {
    p.request();
  }
  assert_eq!(p.signals.lock().unwrap().values, [0, 0, 1, 0, 1, 0].map(Some));
}

#[test]
fn an_ordered_stage_asks_only_the_first_source_and_once_for_each_request() {
  let endless = |id: usize| (0..100).map(move |_| Ok(Some(Some(id))));
  let mut p = Probe::new(true, 3);
  p.request();
  for id in 0..3 {
    assert!(p.attach_with(Slot::Runs, endless(id)));
  }
  assert_eq!(p.asked(), [1, 0, 0]);
  p.request();
  assert_eq!(p.asked(), [2, 0, 0]);

  let mut p = Probe::new(false, 1);
  p.request();
  assert!(p.attach_with(Slot::Runs, endless(0)));
  assert_eq!(p.asked(), [2]);
}

#[test]
fn the_next_source_is_asked_when_it_becomes_the_first() {
  let mut p = Probe::new(true, 2);
  p.request();
  assert!(p.attach(Slot::Runs));
  assert!(p.attach_with(Slot::Runs, [Ok(Some(Some(1))), Ok(None)]));
  assert_eq!(p.asked(), [1, 0]);
  p.emit_and_end(0, true);
  assert_eq!(p.asked(), [1, 1]);
  assert_eq!(p.signals.lock().unwrap().values, [Some(0)]);

  p.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
  p.pump_all();
  p.request();
  assert_eq!(p.signals.lock().unwrap().values, [Some(0), Some(1)]);
  assert!(p.signals.lock().unwrap().completed, "the last source ended with its element");
}

#[test]
fn an_ordered_stage_sees_the_end_of_a_waiting_source_with_the_next_request() {
  for ordered in [true, false] {
    for fails in [true, false] {
      let mut p = Probe::new(ordered, 2);
      p.request();
      assert!(p.attach(Slot::Runs));
      let end = if fails { Err(StreamError::from_message("inner failed")) } else { Ok(None) };
      assert!(p.attach_with(Slot::Runs, [end]));
      if ordered || !fails {
        p.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
        p.pump_all();
        p.emit_and_end(0, true);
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
