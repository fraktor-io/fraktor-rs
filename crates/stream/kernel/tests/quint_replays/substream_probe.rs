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

//! Drives [`GroupByStage`] and [`SplitStage`] through the real [`GraphInterpreter`], with the timers
//! of the stage on a clock that the tests move.

use std::{
  num::NonZeroUsize,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  kernel::{
    attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode, SupervisionStrategyAttribute},
    error::{StreamError, SubscriptionTimeoutError},
    interpreter::{Connection, GraphInterpreter},
    operators::FlowStage,
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    substream::{GroupByStage, SplitStage, SubstreamEvent, SubstreamHandle},
    supervision::SupervisionDecider,
  },
};
use fraktor_stream_kernel_domain::{port::PortPhase, supervision::SupervisionDirective};
use serde::{Deserialize, Serialize};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 100;
const TIMEOUT: Duration = Duration::from_secs(5);
const SOURCE: usize = 0;
const STAGE: usize = 1;
const SINK: usize = 2;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Item {
  Key(u8),
  Split,
  Fail,
}

/// The stage under test: `opMode` of the spec.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Stage {
  GroupBy { recreation: bool },
  SplitWhen,
  SplitAfter,
}

/// What the spec's state says that a user of the stage can see.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Observation {
  sub0: usize,
  sub1: usize,
  booked: usize,
  keep_going: bool,
  pub(crate) parent_in_pulled: bool,
  parent_pull_overlap_count: usize,
  out_pulled: bool,
  upstream_closed: bool,
  downstream_closed: bool,
  pub(crate) stage_completed: bool,
  stage_failed: bool,
}

#[derive(Default)]
struct IoLog {
  /// `in` was pulled, and its element did not arrive yet.
  pending: bool,
  overlaps: usize,
  handles: Vec<SubstreamHandle<Item>>,
  failure: Option<StreamError>,
}

struct Io(Arc<Mutex<IoLog>>);

impl OutHandler for Io {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut log = self.0.lock().expect("log");
    log.overlaps += usize::from(log.pending);
    log.pending = true;
    Ok(())
  }
}

impl InHandler for Io {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let handle = cx.grab(IN)?;
    self.0.lock().expect("log").handles.push(handle);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("log").failure = Some(error);
    Ok(())
  }
}

struct Open {
  handle: SubstreamHandle<Item>,
  key: u8,
  /// The consumer got the element that opened the substream.
  delivered: bool,
}

enum Slot {
  Closed,
  /// The substream of this key is open, and its handle waits for demand on `out`.
  Waiting(u8),
  Open(Open),
}

impl Slot {
  fn state(&self) -> usize {
    match self {
      | Self::Closed => 0,
      | Self::Open(open) if open.handle.is_closed() => 0,
      | Self::Open(open) if open.delivered => 2,
      | Self::Waiting(_) | Self::Open(_) => 1,
    }
  }

  fn open(&mut self) -> &mut Open {
    match self {
      | Self::Open(open) => open,
      | _ => panic!("the slot has no handle"),
    }
  }
}

pub(crate) struct SubstreamProbe {
  graph: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  log: Arc<Mutex<IoLog>>,
  stage: Stage,
  slots: [Slot; 2],
  held_by: Option<usize>,
  next_key: u8,
}

fn splits(item: &Item) -> Result<bool, StreamError> {
  match item {
    | Item::Split => Ok(true),
    | Item::Fail => Err(StreamError::from_message("predicate")),
    | Item::Key(_) => Ok(false),
  }
}

fn key_of(item: &Item) -> Result<u8, StreamError> {
  match item {
    | Item::Key(key) => Ok(*key),
    | Item::Split => Ok(0),
    | Item::Fail => Err(StreamError::from_message("key")),
  }
}

/// Skips an element whose key or predicate failed. Anything else stops the stage: a key beyond the
/// budget, and the cancellation of a split's substream.
fn decide(error: &StreamError) -> SupervisionDirective {
  if ["key", "predicate"].contains(&error.to_string().as_str()) {
    SupervisionDirective::Resume
  } else {
    SupervisionDirective::Stop
  }
}

fn build(stage: Stage, registry: &StageTimerRegistry) -> StageLogic {
  let timeout = u64::try_from(TIMEOUT.as_millis()).expect("millis");
  let attributes =
    Attributes::from_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, timeout))
      .and_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::new(decide)));
  let env = MaterializationEnv::empty();
  let cx = CreateContext::new(&attributes, &env);
  let split = match stage {
    | Stage::GroupBy { recreation } => {
      return GroupByStage::new(NonZeroUsize::new(2).expect("positive"), key_of)
        .with_allow_closed_substream_recreation(recreation)
        .build_stage_logic(STAGE, 0, 1, registry, &attributes)
        .expect("groupBy");
    },
    | Stage::SplitWhen => SplitStage::when(splits),
    | Stage::SplitAfter => SplitStage::after(splits),
  };
  split.create_logic_and_materialized_value(0, 1, &cx).expect("split").0
}

impl SubstreamProbe {
  pub(crate) fn new(stage: Stage) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let logic = build(stage, &registry);
    let log: Arc<Mutex<IoLog>> = Arc::default();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Io(log.clone())));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Io(log.clone())));
    let mut graph = GraphInterpreter::new(
      vec![source, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    let slots = [Slot::Closed, Slot::Closed];
    Self { graph, registry, clock, log, stage, slots, held_by: None, next_key: 0 }
  }

  fn settle(&mut self) {
    self.graph.execute(EVENTS);
    while !self.graph.async_inputs().is_empty() {
      self.graph.run_async_inputs(16, EVENTS);
    }
    assert!(!self.graph.is_suspended(), "the stage did not settle");
  }

  fn on_stage(&mut self, stage: usize, op: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, op).expect("a running stage");
    self.settle();
  }

  fn out_pulled(&self) -> bool {
    let out = self.graph.port_state(1);
    !out.in_closed && !out.out_closed && out.phase == PortPhase::OutReady
  }

  fn offer(&mut self, item: Item) {
    self.log.lock().expect("log").pending = false;
    self.on_stage(SOURCE, |cx| cx.push(OUT, item).expect("demand on `in`"));
  }

  pub(crate) fn pull_out(&mut self) {
    self.on_stage(SINK, |cx| cx.pull(IN).expect("pull `out`"));
  }

  /// Emits `item` while `out` has demand.
  pub(crate) fn push(&mut self, item: Item) {
    if !self.out_pulled() && !self.graph.port_state(1).in_closed {
      self.pull_out();
    }
    self.offer(item);
  }

  pub(crate) fn take_handle(&mut self) -> Option<SubstreamHandle<Item>> {
    self.log.lock().expect("log").handles.pop()
  }

  pub(crate) fn push_open(&mut self, item: Item) -> SubstreamHandle<Item> {
    self.push(item);
    self.take_handle().expect("a substream")
  }

  pub(crate) fn pull(&mut self, handle: &SubstreamHandle<Item>) {
    handle.pull();
    self.settle();
  }

  pub(crate) fn cancel(&mut self, handle: &SubstreamHandle<Item>) {
    handle.cancel(None);
    self.settle();
  }

  pub(crate) fn complete_in(&mut self) {
    self.log.lock().expect("log").pending = false;
    self.on_stage(SOURCE, |cx| cx.complete(OUT));
  }

  pub(crate) fn fail_in(&mut self) {
    self.log.lock().expect("log").pending = false;
    self.on_stage(SOURCE, |cx| cx.fail(OUT, StreamError::from_message("upstream")));
  }

  pub(crate) fn cancel_out(&mut self) {
    self.on_stage(SINK, |cx| cx.cancel(IN, None));
  }

  pub(crate) fn finish(&mut self) {
    self.graph.finish();
  }

  pub(crate) fn failure(&self) -> Option<StreamError> {
    self.log.lock().expect("log").failure.clone()
  }

  /// The lowest closed slot, and a key that may open a substream in it. With recreation the key of a
  /// closed substream comes back.
  fn free_slot(&mut self) -> (usize, u8) {
    let slot = usize::from(self.slots[0].state() != 0);
    if self.stage == (Stage::GroupBy { recreation: true }) {
      return (slot, u8::try_from(slot).expect("a slot"));
    }
    self.next_key += 1;
    (slot, self.next_key)
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.registry.fire_due(&mut self.graph, EVENTS);
    self.settle();
  }

  /// Opens a substream while `out` has demand. Beyond the budget no handle arrives.
  pub(crate) fn open(&mut self) {
    // The deadlines of two substreams differ.
    self.advance(Duration::from_millis(1));
    let (slot, key) = self.free_slot();
    self.push(Item::Key(key));
    if let Some(handle) = self.take_handle() {
      self.slots[slot] = Slot::Open(Open { handle, key, delivered: false });
    }
  }

  pub(crate) fn open_without_demand(&mut self) {
    let (slot, key) = self.free_slot();
    self.offer(Item::Key(key));
    assert!(self.take_handle().is_none(), "`out` has no demand");
    self.slots[slot] = Slot::Waiting(key);
  }

  pub(crate) fn take_waiting(&mut self) {
    self.pull_out();
    let handle = self.take_handle().expect("the waiting substream");
    let slot = self.slots.iter_mut().find(|slot| matches!(slot, Slot::Waiting(_))).expect("a waiting slot");
    if let Slot::Waiting(key) = *slot {
      *slot = Slot::Open(Open { handle, key, delivered: false });
    }
  }

  /// Ends the substream in slot 0 with an element that splits, and opens the next one there.
  pub(crate) fn roll_over(&mut self) {
    self.slots[0].open().handle.pull();
    self.settle();
    self.push(Item::Split);
    assert!(self.slots[0].open().handle.is_closed(), "the split ends the substream");
    self.open();
  }

  /// Emits an element for a substream without demand.
  pub(crate) fn hold(&mut self) {
    let slot = (0..2).max_by_key(|&slot| (self.slots[slot].state(), 1 - slot)).expect("two slots");
    let key = self.slots[slot].open().key;
    self.push(Item::Key(key));
    assert!(self.slots[slot].open().handle.poll_event().is_none(), "the substream has no demand");
    self.held_by = Some(slot);
  }

  /// Pulls the substream that has an element to get, if any.
  pub(crate) fn pull_pending(&mut self) {
    let state = [self.slots[0].state(), self.slots[1].state()];
    let first = state.iter().position(|state| *state == 1);
    let slot = first.or(self.held_by).unwrap_or(usize::from(state[0] != 2));
    self.slots[slot].open().handle.pull();
    self.settle();
    let event = self.slots[slot].open().handle.poll_event();
    let expects_element = first.is_some() || self.held_by == Some(slot);
    assert_eq!(matches!(event, Some(SubstreamEvent::Element(_))), expects_element, "slot {slot} got {event:?}");
    self.slots[slot].open().delivered = true;
    if first.is_none() {
      self.held_by = None;
    }
  }

  pub(crate) fn cancel_substream(&mut self) {
    let slot = usize::from(self.slots[1].state() != 0);
    self.slots[slot].open().handle.cancel(None);
    self.settle();
    self.close(slot);
  }

  pub(crate) fn drop_handle(&mut self) {
    self.slots[0] = Slot::Closed;
    self.settle();
    self.close(0);
  }

  fn close(&mut self, slot: usize) {
    assert_eq!(self.slots[slot].state(), 0, "the substream is closed");
    self.held_by = self.held_by.filter(|owner| *owner != slot);
  }

  /// Moves the clock to the earliest deadline, which must fail one substream with the timeout.
  pub(crate) fn time_out(&mut self) {
    let open = [0, 1].map(|slot| self.slots[slot].state() != 0);
    let deadline = self.registry.next_deadline().expect("a booked timer");
    let deadline = Duration::from_nanos(u64::try_from(deadline).expect("a deadline"));
    self.advance(deadline - self.clock.now());
    let late: Vec<usize> = (0..2).filter(|&slot| open[slot] && self.slots[slot].state() == 0).collect();
    let [slot] = late[..] else { panic!("{late:?} timed out") };
    let event = self.slots[slot].open().handle.poll_event();
    let Some(SubstreamEvent::Fail(error)) = event else { panic!("the late substream got {event:?}") };
    assert!(error.downcast_ref::<SubscriptionTimeoutError>().is_some(), "{error}");
    self.close(slot);
  }

  pub(crate) fn wait_long(&mut self) {
    self.advance(TIMEOUT * 2);
  }

  pub(crate) fn observe(&self) -> Observation {
    let (parent, out) = (self.graph.port_state(0), self.graph.port_state(1));
    let log = self.log.lock().expect("log");
    let stage = self.graph.stage(STAGE);
    let stage_failed = log.failure.is_some();
    Observation {
      sub0: self.slots[0].state(),
      sub1: self.slots[1].state(),
      booked: self.registry.queued(),
      keep_going: stage.shutdown_counter().keep_going,
      parent_in_pulled: !parent.out_closed && parent.phase == PortPhase::OutReady,
      parent_pull_overlap_count: log.overlaps,
      out_pulled: self.out_pulled(),
      upstream_closed: parent.out_closed,
      downstream_closed: out.in_closed,
      stage_completed: !stage_failed && stage.is_finalized(),
      stage_failed,
    }
  }
}
