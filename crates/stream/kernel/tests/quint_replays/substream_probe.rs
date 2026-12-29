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

use fraktor_stream_domain::{port::PortPhase, supervision::SupervisionDirective};
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode, SupervisionStrategyAttribute},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  substream::{GroupByStage, SplitStage, SubstreamEvent},
  supervision::SupervisionDecider,
};
use serde::{Deserialize, Serialize};

use crate::substream_consumer::Consumer;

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

/// The stage under test: `operator` of the spec.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Stage {
  GroupBy { recreation: bool },
  SplitWhen,
  SplitAfter,
}

/// `Slot` of the spec.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "tag")]
enum SlotState {
  Closed,
  FirstPending,
  Active,
  TimedOut,
}

/// What `stage` in the state of the spec says that can be read from the running stage.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Observation {
  sub0: SlotState,
  sub1: SlotState,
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
  handles: Vec<Consumer>,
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
    let consumer = Consumer::of_source(cx.grab(IN)?);
    self.0.lock().expect("log").handles.push(consumer);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("log").failure = Some(error);
    Ok(())
  }
}

struct Open {
  handle: Consumer,
  key: u8,
  /// The consumer got the element that opened the substream.
  delivered: bool,
  /// The consumer pulled, and no element arrived yet.
  waits: bool,
}

enum Slot {
  Closed,
  /// The substream of this key is open, and its handle waits for demand on `out`.
  Waiting(u8),
  Open(Open),
}

impl Slot {
  fn state(&self) -> SlotState {
    match self {
      | Self::Closed => SlotState::Closed,
      | Self::Open(open) if open.handle.has_timed_out() => SlotState::TimedOut,
      | Self::Open(open) if open.handle.is_closed() => SlotState::Closed,
      | Self::Open(open) if open.delivered => SlotState::Active,
      | Self::Waiting(_) | Self::Open(_) => SlotState::FirstPending,
    }
  }

  /// Whether the substream delivered its first element and its consumer asks for nothing.
  fn idle(&self) -> bool {
    self.state() == SlotState::Active && matches!(self, Self::Open(open) if !open.waits)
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
  /// Every key that the `groupBy` stage holds has a clone of this.
  alive: Arc<()>,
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

fn build(stage: Stage, registry: &StageTimerRegistry, alive: &Arc<()>) -> StageLogic {
  let timeout = u64::try_from(TIMEOUT.as_millis()).expect("millis");
  let attributes =
    Attributes::from_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, timeout))
      .and_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::new(decide)));
  match stage {
    | Stage::GroupBy { recreation } => {
      let alive = Arc::downgrade(alive);
      let key = move |item: &Item| Ok((key_of(item)?, alive.upgrade().expect("a running probe")));
      GroupByStage::new(NonZeroUsize::new(2).expect("positive"), key)
        .with_allow_closed_substream_recreation(recreation)
        .build_stage_logic(STAGE, 0, 1, registry, &attributes)
        .expect("groupBy")
    },
    | Stage::SplitWhen => {
      SplitStage::when(splits).build_stage_logic(STAGE, 0, 1, registry, &attributes).expect("split")
    },
    | Stage::SplitAfter => {
      SplitStage::after(splits).build_stage_logic(STAGE, 0, 1, registry, &attributes).expect("split")
    },
  }
}

impl SubstreamProbe {
  pub(crate) fn new(stage: Stage) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let alive = Arc::default();
    let logic = build(stage, &registry, &alive);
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
    Self { graph, registry, clock, log, stage, slots, held_by: None, next_key: 0, alive }
  }

  fn settle(&mut self) {
    self.graph.execute(EVENTS);
    // The consumers run when they are asked for their events.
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

  /// Emits `item` whether `out` has demand or not.
  pub(crate) fn offer(&mut self, item: Item) {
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

  pub(crate) fn take_handle(&mut self) -> Option<Consumer> {
    self.log.lock().expect("log").handles.pop()
  }

  pub(crate) fn push_open(&mut self, item: Item) -> Consumer {
    self.push(item);
    self.take_handle().expect("a substream")
  }

  pub(crate) fn pull(&mut self, handle: &Consumer) {
    handle.pull();
    self.settle();
  }

  pub(crate) fn cancel(&mut self, handle: &Consumer) {
    handle.cancel();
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
    let slot = usize::from(self.slots[0].state() != SlotState::Closed);
    if self.stage == (Stage::GroupBy { recreation: true }) {
      return (slot, u8::try_from(slot).expect("a slot"));
    }
    self.next_key += 1;
    (slot, self.next_key)
  }

  pub(crate) fn advance(&mut self, by: Duration) {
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
      self.slots[slot] = Slot::Open(Open { handle, key, delivered: false, waits: false });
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
      *slot = Slot::Open(Open { handle, key, delivered: false, waits: false });
    }
  }

  /// Ends the substream in slot 0 with an element that splits. `splitWhen` opens the next one there.
  pub(crate) fn roll_over(&mut self) {
    self.push(Item::Split);
    assert!(self.slots[0].open().handle.is_closed(), "the split ends the substream");
    let next = self.take_handle();
    assert_eq!(next.is_some(), self.stage == Stage::SplitWhen, "the handle of the next substream");
    self.slots[0] =
      next.map_or(Slot::Closed, |handle| Slot::Open(Open { handle, key: 0, delivered: false, waits: false }));
  }

  /// Emits an element for a substream without demand.
  pub(crate) fn hold(&mut self) {
    let slot = (0..2)
      .max_by_key(|&slot| (self.slots[slot].idle(), self.slots[slot].state() == SlotState::FirstPending, 1 - slot))
      .expect("two slots");
    let key = self.slots[slot].open().key;
    self.push(Item::Key(key));
    assert!(self.slots[slot].open().handle.poll_event().is_none(), "the substream has no demand");
    self.held_by = Some(slot);
  }

  /// Emits an element for a substream whose consumer waits for it.
  pub(crate) fn deliver(&mut self) {
    let waits = |slot: &Slot| matches!(slot, Slot::Open(open) if open.waits && !open.handle.is_closed());
    let slot = self.slots.iter().position(waits).expect("a waiting consumer");
    let key = self.slots[slot].open().key;
    self.push(Item::Key(key));
    let event = self.slots[slot].open().handle.poll_event();
    assert!(matches!(event, Some(SubstreamEvent::Element(_))), "slot {slot} got {event:?}");
    self.slots[slot].open().waits = false;
  }

  /// Pulls the substream that has an element to get, if any.
  pub(crate) fn pull_pending(&mut self) {
    let state = [self.slots[0].state(), self.slots[1].state()];
    let first = state.iter().position(|state| *state == SlotState::FirstPending);
    let slot = first.or(self.held_by).unwrap_or(usize::from(!self.slots[0].idle()));
    self.slots[slot].open().handle.pull();
    self.settle();
    let event = self.slots[slot].open().handle.poll_event();
    let expects_element = first.is_some() || self.held_by == Some(slot);
    assert_eq!(matches!(event, Some(SubstreamEvent::Element(_))), expects_element, "slot {slot} got {event:?}");
    self.slots[slot].open().delivered = true;
    self.slots[slot].open().waits = !expects_element;
    if first.is_none() {
      self.held_by = None;
    }
  }

  pub(crate) fn cancel_substream(&mut self) {
    let taken = !matches!(self.slots[1], Slot::Waiting(_)) && self.slots[1].state() != SlotState::Closed;
    let slot = usize::from(taken);
    self.slots[slot].open().handle.cancel();
    self.settle();
    assert_eq!(self.slots[slot].state(), SlotState::Closed, "the substream is closed");
    self.held_by = self.held_by.filter(|owner| *owner != slot);
  }

  /// Moves the clock to the earliest deadline.
  pub(crate) fn time_out(&mut self) {
    let deadline = self.registry.next_deadline().expect("a booked timer");
    let deadline = Duration::from_nanos(u64::try_from(deadline).expect("a deadline"));
    self.advance(deadline - self.clock.now());
  }

  pub(crate) fn wait_long(&mut self) {
    self.advance(TIMEOUT * 2);
  }

  /// How many keys the `groupBy` stage holds.
  pub(crate) fn held_keys(&self) -> usize {
    Arc::strong_count(&self.alive) - 1
  }

  /// How many timers are booked.
  pub(crate) fn booked(&self) -> usize {
    self.registry.queued()
  }

  /// The numbers of the timers that are booked.
  pub(crate) fn booked_numbers(&self) -> Vec<u32> {
    let active = |number: &u32| self.registry.slot(STAGE, TimerKey::new(*number)).is_some_and(|slot| slot.is_active());
    (0..8).filter(active).collect()
  }

  pub(crate) fn observe(&self) -> Observation {
    let (parent, out) = (self.graph.port_state(0), self.graph.port_state(1));
    let log = self.log.lock().expect("log");
    let stage = self.graph.stage(STAGE);
    let stage_failed = log.failure.is_some();
    // A substream that waits for demand has no consumer that could see its end.
    let state = |slot: &Slot| match slot {
      | Slot::Waiting(_) if stage.is_finalized() => SlotState::Closed,
      | Slot::Open(open) if stage.is_finalized() && open.handle.has_timed_out() => SlotState::Closed,
      | slot => slot.state(),
    };
    Observation {
      sub0: state(&self.slots[0]),
      sub1: state(&self.slots[1]),
      booked: self.booked(),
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
