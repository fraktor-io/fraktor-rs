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

//! Model-based tests that replay `specs/function_ref.qnt` traces against
//! [`FunctionRef`](crate::kernel::actor::FunctionRef) and
//! [`Executor`](super::super::Executor) via `quint-connect`.
//!
//! The stepped stop of a parent (#637) is one call to the implementation:
//! its references end inside that call, and a termination callback is the
//! only place where something else can happen between two of them. So the
//! driver keeps the steps between `BeginStop` and `FinishStop` as a
//! script. At `FinishStop`, it runs the real stop and compares the
//! state, including how many termination callbacks ran for each ref, whether
//! a failing callback was reported as an `Error`, and whether its panic
//! reached the caller (#578).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::ToString,
  vec::Vec,
};
use core::{
  any::{Any, TypeId},
  panic::AssertUnwindSafe,
  sync::atomic::{AtomicI64, AtomicUsize, Ordering},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use super::{
  catching_executor, death_watch_executor, Actor, ActorContext, ActorRef, EventStreamBus, Executor, Message, Props,
};
use crate::kernel::{
  actor::{
    dead_letter::DeadLetter,
    logging::{EventSink, LogEvent, LogLevel},
    FunctionRef, Terminated,
  },
  event::EventClass,
  sync::{Arc, Weak},
  tests::{assert_rejects_run_mutants, pick_bool, pick_i64, rejected_as_named, run_mbt, run_mbt_with_step, RunMutant},
};

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::executor::dispatcher_execution_context::DISPATCHER_LOG_SOURCE;
use alloc::vec;
use core::result;
use std::env;
use std::io;
use std::panic;
const PROBE_ID: i64 = 999;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/function_ref_contract.qnt";
const NAMED_RUN_SEED: &str = "0x896";
const REMOVAL_RUN: &str = "removingARefReleasesOnlyItsOwnedKeyTest";
const WRONG_PARENT_RUN: &str = "aDifferentParentCannotRemoveTheRefTest";
const SIBLING_STOP_RUN: &str = "aCallbackStopsAnUnwatchedSiblingOnceTest";
const FAILED_CALLBACK_RUN: &str = "aFailedCallbackIsReportedAndTheStopFinishesTest";
const WATCH_ENDED_RUN: &str = "watchingAnEndedRefRegistersUntilUnwatchTest";
const NO_SENDER_RUN: &str = "noSenderReachesTheFunctionAsNoneTest";
const NO_SENDER_DEAD_LETTER_RUN: &str = "aNoSenderDeadLetterComesFromDeadLettersTest";
const SEND_TO: &str =
  "action sendTo(r: int, fromNoSender: bool): bool = sendToWith(r, fromNoSender, fromNoSender, fromNoSender)";
const NO_SENDER_AS_A_STAND_IN: &str =
  "action sendTo(r: int, fromNoSender: bool): bool = sendToBugNoSenderAsAStandIn(r, fromNoSender)";

type RefIds = BTreeMap<(u64, u32), i64>;

struct Payload;

/// The value a termination callback panics with when the model's
/// `callbackFails` asks it to.
struct CallbackFailure;

/// Counts the `Error` events the dispatcher publishes for a
/// [`CallbackFailure`], as Pekko's `reportFailure` publishes a callback that
/// throws (`AbstractDispatcher.scala:220-224`).
struct CallbackFailureReports(Arc<AtomicUsize>);

impl EventSink for CallbackFailureReports {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error
      && event.log_source() == DISPATCHER_LOG_SOURCE
      && event.cause_type_id() == Some(TypeId::of::<CallbackFailure>())
    {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// What the termination callbacks do while the real stop of a parent runs.
struct StopScript {
  /// The references a callback stops right after the given reference ends.
  after: Vec<(ActorRef, Vec<(ActorRef, FunctionRef)>)>,
  /// The handle whose end makes a callback panic.
  fail_at: Option<ActorRef>,
  /// Whether the scripted callback has panicked.
  failed: bool,
  /// The `Error` reports the callback right after the panicking one saw:
  /// the first production callback boundary after the failure (#578).
  reports_at_next_callback: Option<usize>,
}

impl StopScript {
  fn take_after(&mut self, stopped: &ActorRef) -> Vec<(ActorRef, FunctionRef)> {
    let index = self.after.iter().position(|(ended, _)| ended == stopped);
    index.map(|index| self.after.remove(index).1).unwrap_or_default()
  }

  fn take_failure(&mut self, stopped: &ActorRef) -> bool {
    if self.fail_at.as_ref() == Some(stopped) {
      self.fail_at = None;
      self.failed = true;
      return true;
    }
    false
  }

  fn observe_reports_after_failure(&mut self, reports: usize) {
    if self.failed && self.reports_at_next_callback.is_none() {
      self.reports_at_next_callback = Some(reports);
    }
  }
}

/// The model's stepped stop of a parent, from `beginStopStep` to
/// `finishStop`.
struct SteppedStop {
  actor: i64,
  /// The parent's references the stop has not reached yet, in registration
  /// order (the model's `pending`).
  pending: Vec<i64>,
  /// The references the stop itself ended so far, in order.
  ended: Vec<i64>,
  /// The references a callback stops before any of the parent's ended.
  before: Vec<i64>,
  /// The references a callback stops right after the given one ended.
  after: Vec<(i64, Vec<i64>)>,
  /// Every reference a callback stopped during this stop.
  removed: BTreeSet<i64>,
  fails: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct PairMultiset(BTreeMap<(i64, i64), usize>);

impl PairMultiset {
  fn record(&mut self, pair: (i64, i64)) {
    *self.0.entry(pair).or_insert(0) += 1;
  }
}

impl<'de> Deserialize<'de> for PairMultiset {
  fn deserialize<D>(deserializer: D) -> result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    let items = Vec::<(i64, i64)>::deserialize(deserializer)?;
    let mut map = BTreeMap::new();
    for pair in items {
      *map.entry(pair).or_insert(0) += 1;
    }
    Ok(Self(map))
  }
}

struct SpawnChild {
  slot: Arc<spin::Mutex<Option<ActorRef>>>,
}

struct ParentActor;

impl Actor for ParentActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of(Props::new(|| ParentActor), "super").expect("spawn child actor 2");
      *cmd.slot.lock() = Some(child);
    };
    Ok(())
  }
}

fn spawn_actor_two(executor: &Executor, actor_one: &ActorRef) -> ActorRef {
  let child_slot = Arc::new(spin::Mutex::new(None));
  let sender = executor.dead_letters();
  actor_one.send_message(Message::new(SpawnChild { slot: Arc::clone(&child_slot) }), sender);
  executor.run_until_idle();
  let child = child_slot.lock().take();
  child.expect("actor 1 spawned child actor 2")
}

struct ProbeActor {
  ref_ids: Arc<spin::Mutex<RefIds>>,
  terminated: Arc<spin::Mutex<PairMultiset>>,
}

fn lookup_ref_id(ref_ids: &RefIds, target: &ActorRef) -> i64 {
  *ref_ids.get(&target.key()).expect("watched target must be a tracked FunctionRef")
}

impl Actor for ProbeActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(term) = message.downcast_ref::<Terminated>() {
      let target_id = lookup_ref_id(&self.ref_ids.lock(), term.target());
      self.terminated.lock().record((PROBE_ID, target_id));
    };
    Ok(())
  }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct NonSelfPairSet(BTreeSet<(i64, i64)>);

impl<'de> Deserialize<'de> for NonSelfPairSet {
  fn deserialize<D>(deserializer: D) -> result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    let items = BTreeSet::<(i64, i64)>::deserialize(deserializer)?;
    Ok(Self(items.into_iter().filter(|(w, r)| w != r).collect()))
  }
}

// Compare the number of ends per ref. The model's clock orders ends against message sends.
fn deserialize_ended_refs<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<Vec<i64>, D::Error> {
  let mut ended_refs: Vec<_> = Vec::<(i64, i64)>::deserialize(deserializer)?.into_iter().map(|(_, id)| id).collect();
  ended_refs.sort_unstable();
  Ok(ended_refs)
}

#[derive(Debug, Deserialize)]
struct FunctionRefState {
  registered: BTreeSet<i64>,
  #[serde(rename = "ownedKeys")]
  owned_keys: BTreeSet<(i64, i64)>,
  #[serde(rename = "endLog", deserialize_with = "deserialize_ended_refs")]
  ended_refs: Vec<i64>,
  #[serde(rename = "aliveActors")]
  alive_actors: BTreeSet<i64>,
  #[serde(rename = "deliveryWatchers")]
  delivery_watchers: NonSelfPairSet,
  watching: BTreeSet<(i64, i64)>,
  #[serde(rename = "terminatedList")]
  terminated_list: PairMultiset,
  #[serde(rename = "nextRef")]
  next_ref: i64,
  forwarded: i64,
  #[serde(rename = "deadMessages")]
  dead_messages: i64,
  #[serde(rename = "noneSeen")]
  none_seen: i64,
  #[serde(rename = "deadFromDeadLetters")]
  dead_from_dead_letters: i64,
  pending: Vec<i64>,
  stopper: i64,
  failed: bool,
  reported: bool,
  escaped: bool,
}

/// Compares only the progress of a stepped stop while it runs: the
/// implementation's stop is one call, so its references, notices, and the
/// parent itself are compared once the model's `finishStop` has run it.
impl PartialEq for FunctionRefState {
  fn eq(&self, other: &Self) -> bool {
    let progress = self.pending == other.pending
      && self.stopper == other.stopper
      && self.failed == other.failed
      && self.escaped == other.escaped;
    if !progress || self.stopper != -1 {
      return progress;
    }
    self.registered == other.registered
      && self.owned_keys == other.owned_keys
      && self.ended_refs == other.ended_refs
      && self.alive_actors == other.alive_actors
      && self.delivery_watchers == other.delivery_watchers
      && self.watching == other.watching
      && self.terminated_list == other.terminated_list
      && self.next_ref == other.next_ref
      && self.forwarded == other.forwarded
      && self.dead_messages == other.dead_messages
      && self.none_seen == other.none_seen
      && self.dead_from_dead_letters == other.dead_from_dead_letters
      && self.reported == other.reported
  }
}

struct FunctionRefDriver {
  gate: Arc<Executor>,
  _dead_letter_bus: EventStreamBus,
  actor1: ActorRef,
  actor2: ActorRef,
  previous_actor2: Option<ActorRef>,
  probe: ActorRef,
  frefs: Vec<(i64, FunctionRef)>,
  delivery_watchers: BTreeSet<(i64, i64)>,
  ref_ids: Arc<spin::Mutex<RefIds>>,
  ended_refs: Arc<spin::Mutex<Vec<i64>>>,
  terminated: Arc<spin::Mutex<PairMultiset>>,
  spec_cascade_adjust_add: PairMultiset,
  spec_cascade_adjust_sub: PairMultiset,
  forwarded: Arc<AtomicI64>,
  dead_messages: Arc<AtomicI64>,
  none_seen: Arc<AtomicI64>,
  dead_from_dead_letters: Arc<AtomicI64>,
  immediate_ended_watch_hits: Arc<AtomicUsize>,
  stop: Option<SteppedStop>,
  script: Arc<spin::Mutex<Option<StopScript>>>,
  failed: bool,
  /// The `Error` reports of a [`CallbackFailure`] since the stop began.
  reports: Arc<AtomicUsize>,
  /// Whether a [`CallbackFailure`] reached the caller of the stop.
  caught_failure: bool,
  /// The reports the callback right after the failing one saw, in the last
  /// stop whose callback failed.
  reports_at_next_callback: Option<usize>,
}

impl FunctionRefDriver {
  fn reset(&mut self) {
    // The model is the contract of a system with a catcher: a termination
    // callback that fails does not cut the stop short (#637).
    let executor = catching_executor("DeathWatch");
    let reports = Arc::new(AtomicUsize::new(0));
    executor.set_event_sink(Arc::new(CallbackFailureReports(Arc::clone(&reports))));
    let dead_letter_bus = EventStreamBus::new();
    executor.set_dead_letter_bus(dead_letter_bus.downgrade());

    let dead_messages = Arc::new(AtomicI64::new(0));
    let dead_counter = Arc::clone(&dead_messages);
    let dead_from_dead_letters = Arc::new(AtomicI64::new(0));
    let from_dead_letters_counter = Arc::clone(&dead_from_dead_letters);
    let system_dead_letters = executor.dead_letters();
    let collector =
      executor.function_ref("mbtFunctionRefDeadLetters", move |_: Option<&ActorRef>, message: Message| {
        if message.is::<Payload>() {
          dead_counter.fetch_add(1, Ordering::SeqCst);
        } else if let Some(letter) = message.downcast_ref::<DeadLetter>().filter(|dl| dl.message().is::<Payload>()) {
          dead_counter.fetch_add(1, Ordering::SeqCst);
          if letter.sender() == &system_dead_letters {
            from_dead_letters_counter.fetch_add(1, Ordering::SeqCst);
          }
        }
      });
    dead_letter_bus.subscribe(Some(collector), EventClass::of::<DeadLetter>());

    let ref_ids = Arc::new(spin::Mutex::new(RefIds::new()));
    let ended_refs = Arc::new(spin::Mutex::new(Vec::new()));
    observe_ends(&executor, &ref_ids, &ended_refs);
    let terminated = Arc::new(spin::Mutex::new(PairMultiset::default()));
    let forwarded = Arc::new(AtomicI64::new(0));

    let actor1 = executor.try_spawn_user(Props::new(|| ParentActor), Some("sup-super")).expect("spawn actor 1");
    let actor2 = spawn_actor_two(&executor, &actor1);

    let probe = executor
      .try_spawn_user(
        Props::new({
          let ref_ids = Arc::clone(&ref_ids);
          let terminated = Arc::clone(&terminated);
          move || ProbeActor { ref_ids: Arc::clone(&ref_ids), terminated: Arc::clone(&terminated) }
        }),
        Some("probe"),
      )
      .expect("spawn probe actor");
    executor.run_until_idle();

    let gate = Arc::new(executor);
    let script = Arc::new(spin::Mutex::new(None));
    install_stop_script(&gate, &script, &reports);

    self.gate = gate;
    self.script = script;
    self.stop = None;
    self.failed = false;
    self.reports = reports;
    self.caught_failure = false;
    self.reports_at_next_callback = None;
    self._dead_letter_bus = dead_letter_bus;
    self.actor1 = actor1;
    self.actor2 = actor2;
    self.previous_actor2 = None;
    self.probe = probe;
    self.frefs.clear();
    self.delivery_watchers.clear();
    self.ref_ids = ref_ids;
    self.ended_refs = ended_refs;
    self.terminated = terminated;
    self.spec_cascade_adjust_add = PairMultiset::default();
    self.spec_cascade_adjust_sub = PairMultiset::default();
    self.forwarded = forwarded;
    self.dead_messages = dead_messages;
    self.none_seen = Arc::new(AtomicI64::new(0));
    self.dead_from_dead_letters = dead_from_dead_letters;
  }

  fn executor(&self) -> &Executor {
    &self.gate
  }

  fn recreate_actor_two(&mut self) {
    let previous = self.actor2.clone();
    self.executor().stop(&previous);
    self.executor().run_until_idle();
    self.actor2 = spawn_actor_two(self.executor(), &self.actor1);
    assert_eq!(previous.path(), self.actor2.path());
    assert_ne!(previous, self.actor2);
    self.previous_actor2 = Some(previous);
  }

  fn actor_ref(&self, id: i64) -> Result<&ActorRef> {
    match id {
      | 1 => Ok(&self.actor1),
      | 2 => Ok(&self.actor2),
      | other => Err(io::Error::other(format!("unexpected actor id `{other}`")).into()),
    }
  }

  fn is_registered(&self, target: &ActorRef) -> bool {
    self.gate.owns(target) && target.function_ref_state().is_some_and(|state| state.is_live())
  }

  fn owned_keys(&self) -> BTreeSet<(i64, i64)> {
    let ids = self.ref_ids.lock();
    let mut keys = BTreeSet::new();
    for (parent_id, parent) in [(1, Some(&self.actor1)), (2, Some(&self.actor2)), (2, self.previous_actor2.as_ref())] {
      if let Some(hub) = parent.and_then(ActorRef::children_hub) {
        let refs: Vec<ActorRef> = hub.state.with(|s| s.function_refs.values().flatten().cloned().collect());
        for reference in refs {
          if let Some(&id) = ids.get(&reference.key()) {
            keys.insert((id, parent_id));
          }
        }
      }
    }
    keys
  }

  fn remove_ref_now(&mut self, r: usize) -> Result {
    let (parent_id, fref) = self.frefs[r].clone();
    let parent_ref = self.actor_ref(parent_id)?.clone();
    self.executor().remove_function_ref(&parent_ref, &fref).expect("the parent made the reference");
    self.executor().run_until_idle();
    let r_id = r as i64;
    self.delivery_watchers.retain(|&(w, t)| w != r_id && t != r_id);
    Ok(())
  }

  fn stepped_stop(&mut self) -> Result<&mut SteppedStop> {
    self.stop.as_mut().ok_or_else(|| io::Error::other("a stepped-stop action outside a stepped stop").into())
  }

  /// Runs the real stop of the parent with the script the model built, and
  /// records whether the callback's failure reaches this caller.
  fn finish_stop(&mut self) -> Result {
    let stop = self.stop.take().ok_or_else(|| io::Error::other("finishStop outside a stepped stop"))?;
    for &r in &stop.before {
      self.remove_ref_now(r as usize)?;
    }
    let mut after = Vec::with_capacity(stop.after.len());
    for (ended, stopped) in &stop.after {
      let mut targets = Vec::with_capacity(stopped.len());
      for &r in stopped {
        let (parent_id, fref) = self.frefs[r as usize].clone();
        targets.push((self.actor_ref(parent_id)?.clone(), fref));
      }
      after.push((self.frefs[*ended as usize].1.as_actor_ref(), targets));
    }
    let target = self.actor_ref(stop.actor)?.clone();
    let fail_at = match stop.ended.first() {
      | Some(&first) => self.frefs[first as usize].1.as_actor_ref(),
      | None => target.clone(),
    };
    *self.script.lock() =
      Some(StopScript { after, fail_at: stop.fails.then_some(fail_at), failed: false, reports_at_next_callback: None });
    let gate = Arc::clone(&self.gate);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      Executor::lend(&gate, |executor| {
        executor.stop(&target);
        executor.run_until_idle();
      });
    }));
    self.reports_at_next_callback = self.script.lock().take().and_then(|script| script.reports_at_next_callback);
    if let Err(payload) = outcome {
      if !payload.is::<CallbackFailure>() {
        panic::resume_unwind(payload);
      }
      self.caught_failure = true;
    }
    self.executor().run_until_idle();
    let live: BTreeSet<i64> = self
      .frefs
      .iter()
      .enumerate()
      .filter(|(_, (_, fref))| self.is_registered(&fref.as_actor_ref()))
      .map(|(i, _)| i as i64)
      .collect();
    self.delivery_watchers.retain(|(w, t)| live.contains(w) && live.contains(t));
    Ok(())
  }
}

fn observe_ends(executor: &Executor, ref_ids: &Arc<spin::Mutex<RefIds>>, ended_refs: &Arc<spin::Mutex<Vec<i64>>>) {
  let ref_ids = Arc::downgrade(ref_ids);
  let ended_refs = Arc::downgrade(ended_refs);
  executor.on_termination(move |target| {
    let (Some(ref_ids), Some(ended_refs)) = (ref_ids.upgrade(), ended_refs.upgrade()) else {
      return;
    };
    let id = ref_ids.lock().get(&target.key()).copied();
    if let Some(id) = id {
      ended_refs.lock().push(id);
    }
  });
}

/// Registers the termination callbacks that play a [`StopScript`] back:
/// the first stops the scripted references once the given one has ended,
/// the second panics on the scripted end, and the third, the next callback
/// the executor runs after that panic, reads how many reports the failure
/// has had by then (#578). Outside a stepped stop the script is empty and
/// they do nothing.
fn install_stop_script(
  gate: &Arc<Executor>,
  script: &Arc<spin::Mutex<Option<StopScript>>>,
  reports: &Arc<AtomicUsize>,
) {
  let weak_gate: Weak<Executor> = Arc::downgrade(gate);
  let stops = Arc::clone(script);
  gate.on_termination(move |stopped: &ActorRef| {
    let targets = stops.lock().as_mut().map(|script| script.take_after(stopped)).unwrap_or_default();
    if targets.is_empty() {
      return;
    }
    let Some(gate) = weak_gate.upgrade() else {
      return;
    };
    Executor::lend(&gate, |executor| {
      for (parent, reference) in &targets {
        executor.remove_function_ref(parent, reference).expect("the parent made the reference");
      }
    });
  });
  let failures = Arc::clone(script);
  gate.on_termination(move |stopped: &ActorRef| {
    let fails = failures.lock().as_mut().is_some_and(|script| script.take_failure(stopped));
    if fails {
      panic::panic_any(CallbackFailure);
    }
  });
  let boundary = Arc::clone(script);
  let reports = Arc::clone(reports);
  gate.on_termination(move |_: &ActorRef| {
    if let Some(script) = boundary.lock().as_mut() {
      script.observe_reports_after_failure(reports.load(Ordering::SeqCst));
    }
  });
}

impl Default for FunctionRefDriver {
  fn default() -> Self {
    let executor = death_watch_executor();
    let dead_letter_bus = EventStreamBus::new();
    let placeholder = executor.try_spawn_user(Props::new(|| super::Guardian), None).expect("placeholder");
    let mut driver = Self {
      gate: Arc::new(executor),
      _dead_letter_bus: dead_letter_bus,
      actor1: placeholder.clone(),
      actor2: placeholder.clone(),
      previous_actor2: None,
      probe: placeholder,
      frefs: Vec::new(),
      delivery_watchers: BTreeSet::new(),
      ref_ids: Arc::new(spin::Mutex::new(RefIds::new())),
      ended_refs: Arc::new(spin::Mutex::new(Vec::new())),
      terminated: Arc::new(spin::Mutex::new(PairMultiset::default())),
      spec_cascade_adjust_add: PairMultiset::default(),
      spec_cascade_adjust_sub: PairMultiset::default(),
      forwarded: Arc::new(AtomicI64::new(0)),
      dead_messages: Arc::new(AtomicI64::new(0)),
      none_seen: Arc::new(AtomicI64::new(0)),
      dead_from_dead_letters: Arc::new(AtomicI64::new(0)),
      immediate_ended_watch_hits: Arc::new(AtomicUsize::new(0)),
      stop: None,
      script: Arc::new(spin::Mutex::new(None)),
      failed: false,
      reports: Arc::new(AtomicUsize::new(0)),
      caught_failure: false,
      reports_at_next_callback: None,
    };
    driver.reset();
    driver
  }
}

impl State<FunctionRefDriver> for FunctionRefState {
  fn from_driver(driver: &FunctionRefDriver) -> Result<Self> {
    let mut registered = BTreeSet::new();
    for (idx, (_, fref)) in driver.frefs.iter().enumerate() {
      if driver.is_registered(&fref.as_actor_ref()) {
        registered.insert(idx as i64);
      }
    }

    let mut alive_actors = BTreeSet::new();
    if driver.executor().is_live(&driver.actor1) {
      alive_actors.insert(1);
    }
    if driver.executor().is_live(&driver.actor2) {
      alive_actors.insert(2);
    }

    let mut delivery_watchers = BTreeSet::new();
    for (r_idx, (_, r_ref)) in driver.frefs.iter().enumerate() {
      let target = r_ref.as_actor_ref();
      if driver.executor().is_watching(&driver.probe, &target) {
        delivery_watchers.insert((PROBE_ID, r_idx as i64));
      }
      for (w_idx, (_, w_ref)) in driver.frefs.iter().enumerate() {
        if w_idx != r_idx && driver.executor().is_watching(&w_ref.as_actor_ref(), &target) {
          delivery_watchers.insert((w_idx as i64, r_idx as i64));
        }
      }
    }

    let mut watching = BTreeSet::new();
    for (w_idx, (_, w_ref)) in driver.frefs.iter().enumerate() {
      for (r_idx, (_, r_ref)) in driver.frefs.iter().enumerate() {
        if driver.executor().function_ref_is_watching(w_ref, &r_ref.as_actor_ref()) {
          watching.insert((w_idx as i64, r_idx as i64));
        }
      }
    }

    let mut terminated_map = driver.terminated.lock().0.clone();
    // Reconcile only the documented spec-vs-implementation cascade ordering gap in
    // `function_ref.qnt::noticesForSeq` (registration id `x < r` vs Pekko's child-before-parent
    // termination order during `stopActor(1)` while child `actor 2` is alive).
    for (pair, count) in &driver.spec_cascade_adjust_sub.0 {
      let entry = terminated_map.get_mut(pair).expect("child-before-parent cascade must have delivered (w, r)");
      assert!(*entry >= *count, "child-before-parent cascade delivery count underflow for {pair:?}");
      *entry -= *count;
      if *entry == 0 {
        terminated_map.remove(pair);
      }
    }
    for (pair, count) in &driver.spec_cascade_adjust_add.0 {
      *terminated_map.entry(*pair).or_insert(0) += *count;
    }
    let terminated_list = PairMultiset(terminated_map);
    let mut ended_refs = driver.ended_refs.lock().clone();
    ended_refs.sort_unstable();
    // A failure counts as reported only when the report is already there at
    // the next callback boundary, not later in the stop (#578).
    let reported = match (driver.reports.load(Ordering::SeqCst), driver.reports_at_next_callback) {
      | (0, _) => false,
      | (1, None | Some(1)) => true,
      | (1, Some(_)) => false,
      | (reports, _) => return Err(io::Error::other(format!("one failure reported {reports} times")).into()),
    };

    Ok(Self {
      registered,
      owned_keys: driver.owned_keys(),
      ended_refs,
      alive_actors,
      delivery_watchers: NonSelfPairSet(delivery_watchers),
      watching,
      terminated_list,
      next_ref: driver.frefs.len() as i64,
      forwarded: driver.forwarded.load(Ordering::SeqCst),
      dead_messages: driver.dead_messages.load(Ordering::SeqCst),
      none_seen: driver.none_seen.load(Ordering::SeqCst),
      dead_from_dead_letters: driver.dead_from_dead_letters.load(Ordering::SeqCst),
      pending: driver.stop.as_ref().map(|stop| stop.pending.clone()).unwrap_or_default(),
      stopper: driver.stop.as_ref().map_or(-1, |stop| stop.actor),
      failed: driver.failed,
      reported,
      escaped: driver.caught_failure,
    })
  }
}

impl ReplayDriver for FunctionRefDriver {
  type State = FunctionRefState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(quint_connect::Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {
        self.reset();
      },
      | "AddRef" => {
        let parent_id = pick_i64(step, "parent")?;
        let parent_ref = self.actor_ref(parent_id)?.clone();
        let new_id = self.frefs.len() as i64;
        let ref_ids = Arc::clone(&self.ref_ids);
        let terminated = Arc::clone(&self.terminated);
        let forwarded = Arc::clone(&self.forwarded);
        let none_seen = Arc::clone(&self.none_seen);
        let fref = self.executor().add_function_ref(&parent_ref, move |sender: Option<&ActorRef>, message: Message| {
          if let Some(term) = message.downcast_ref::<Terminated>() {
            assert_eq!(sender, Some(term.target()), "Terminated sender must be the ended FunctionRef itself");
            let target_id = lookup_ref_id(&ref_ids.lock(), term.target());
            terminated.lock().record((new_id, target_id));
          } else if message.is::<Payload>() {
            forwarded.fetch_add(1, Ordering::SeqCst);
            if sender.is_none() {
              none_seen.fetch_add(1, Ordering::SeqCst);
            }
          }
        });
        self.ref_ids.lock().insert(fref.as_actor_ref().key(), new_id);
        self.frefs.push((parent_id, fref));
      },
      | "RemoveRef" => {
        let r = pick_i64(step, "r")?;
        match self.stop.as_mut() {
          | Some(stop) => {
            stop.removed.insert(r);
            match stop.ended.last().copied() {
              | Some(ended) => match stop.after.iter().position(|(after, _)| *after == ended) {
                | Some(index) => stop.after[index].1.push(r),
                | None => stop.after.push((ended, vec![r])),
              },
              | None => stop.before.push(r),
            }
          },
          | None => self.remove_ref_now(r as usize)?,
        }
      },
      | "RecreateParentAtSamePath" => self.recreate_actor_two(),
      | "RejectWrongParent" => {
        let parent = self.previous_actor2.as_ref().expect("the previous parent at the same path");
        let reference = &self.frefs[pick_i64(step, "r")? as usize].1;
        assert!(!self.executor().try_remove_function_ref(parent, &reference.as_actor_ref()));
        let removal = self.executor().remove_function_ref(parent, reference);
        assert!(removal.is_err(), "removal from a different parent's cell must be refused");
      },
      | "BeginStop" => {
        let a = pick_i64(step, "a")?;
        let pending: Vec<i64> = self
          .frefs
          .iter()
          .enumerate()
          .filter(|(_, (parent, fref))| *parent == a && self.is_registered(&fref.as_actor_ref()))
          .map(|(i, _)| i as i64)
          .collect();
        self.failed = false;
        self.reports.store(0, Ordering::SeqCst);
        self.reports_at_next_callback = None;
        self.stop = Some(SteppedStop {
          actor: a,
          pending,
          ended: Vec::new(),
          before: Vec::new(),
          after: Vec::new(),
          removed: BTreeSet::new(),
          fails: false,
        });
      },
      | "StopNextRef" => {
        let stop = self.stepped_stop()?;
        let head = stop.pending.remove(0);
        if !stop.removed.contains(&head) {
          stop.ended.push(head);
        }
      },
      | "CallbackFails" => {
        self.stepped_stop()?.fails = true;
        self.failed = true;
      },
      | "FinishStop" => self.finish_stop()?,
      // Only the defect of #578 lets a failure escape. The implementation
      // has nothing to do here: whether the failure reached the caller is
      // read from the stop itself.
      | "Escape" => {},
      | "StopActor" => {
        let a = pick_i64(step, "a")?;
        let both_alive = a == 1 && self.executor().is_live(&self.actor1) && self.executor().is_live(&self.actor2);
        let live_refs: BTreeSet<i64> = self
          .frefs
          .iter()
          .enumerate()
          .filter(|(_, (_, fref))| self.is_registered(&fref.as_actor_ref()))
          .map(|(i, _)| i as i64)
          .collect();
        let cross_pairs: Vec<(i64, i64, i64, i64)> = if both_alive {
          let mut pairs = BTreeSet::new();
          for &w in &live_refs {
            for &r in &live_refs {
              if w == r {
                continue;
              }
              let watched = self.delivery_watchers.contains(&(w, r))
                || self
                  .executor()
                  .function_ref_is_watching(&self.frefs[w as usize].1, &self.frefs[r as usize].1.as_actor_ref());
              if watched {
                let pw = self.frefs[w as usize].0;
                let pr = self.frefs[r as usize].0;
                if pw != pr {
                  pairs.insert((w, r, pw, pr));
                }
              }
            }
          }
          pairs.into_iter().collect()
        } else {
          Vec::new()
        };
        let before_counts: Vec<((i64, i64), usize)> = cross_pairs
          .iter()
          .map(|&(w, r, _, _)| ((w, r), self.terminated.lock().0.get(&(w, r)).copied().unwrap_or(0)))
          .collect();
        let target = self.actor_ref(a)?.clone();
        self.executor().stop(&target);
        self.executor().run_until_idle();
        for (&(w, r, pw, pr), &(_, before)) in cross_pairs.iter().zip(before_counts.iter()) {
          let after = self.terminated.lock().0.get(&(w, r)).copied().unwrap_or(0);
          if pw == 1 && pr == 2 {
            // Child actor 2 stops before parent actor 1: parent's ref `w` must observe child's ref
            // `r`.
            assert_eq!(after, before + 1, "parent ref {w} must receive Terminated for child ref {r}");
            if w < r {
              self.spec_cascade_adjust_sub.record((w, r));
            }
          } else if pw == 2 && pr == 1 {
            // Child actor 2 stops before parent actor 1: child's ref `w` already ended before
            // parent's ref `r`.
            assert_eq!(after, before, "child ref {w} must not receive Terminated for parent ref {r}");
            if w > r {
              self.spec_cascade_adjust_add.record((w, r));
            }
          }
        }
        let stopped_refs: BTreeSet<i64> =
          live_refs.into_iter().filter(|&id| !self.is_registered(&self.frefs[id as usize].1.as_actor_ref())).collect();
        self.delivery_watchers.retain(|&(w, t)| !stopped_refs.contains(&w) && !stopped_refs.contains(&t));
      },
      | "WatchByActor" => {
        let r = pick_i64(step, "r")? as usize;
        let target = self.frefs[r].1.as_actor_ref();
        self.executor().watch(&self.probe, &target);
        self.executor().run_until_idle();
      },
      | "WatchByRef" => {
        let w = pick_i64(step, "w")? as usize;
        let r = pick_i64(step, "r")? as usize;
        let watcher = self.frefs[w].1.clone();
        let target = self.frefs[r].1.as_actor_ref();
        let was_ended = !self.is_registered(&target);
        let pair = (w as i64, r as i64);
        let before = self.terminated.lock().0.get(&pair).copied().unwrap_or(0);
        self.executor().function_ref_watch(&watcher, &target);
        if was_ended {
          let after_immediate = self.terminated.lock().0.get(&pair).copied().unwrap_or(0);
          assert_eq!(
            after_immediate,
            before + 1,
            "each watch of an ended ref must deliver one Terminated immediately before run_until_idle"
          );
          self.immediate_ended_watch_hits.fetch_add(1, Ordering::SeqCst);
        }
        self.executor().run_until_idle();
      },
      | "WatchByRefDelivery" => {
        let w = pick_i64(step, "w")? as usize;
        let r = pick_i64(step, "r")? as usize;
        let watcher = self.frefs[w].1.as_actor_ref();
        let target = self.frefs[r].1.as_actor_ref();
        self.executor().watch(&watcher, &target);
        self.executor().run_until_idle();
        assert!(
          !self.executor().is_watching(&watcher, &target),
          "externally triggered watch on a FunctionRef is ignored (ActorRef.scala:985-989, #2624)"
        );
      },
      | "UnwatchByRef" => {
        let w = pick_i64(step, "w")? as usize;
        let r = pick_i64(step, "r")? as usize;
        let watcher = self.frefs[w].1.clone();
        let target = self.frefs[r].1.as_actor_ref();
        self.executor().function_ref_unwatch(&watcher, &target);
        self.executor().run_until_idle();
      },
      | "SendTo" => {
        let r = pick_i64(step, "r")? as usize;
        let target = self.frefs[r].1.as_actor_ref();
        let sender = if pick_bool(step, "fromNoSender")? { target.no_sender() } else { self.probe.clone() };
        self.frefs[r].1.tell(Payload, sender);
        self.executor().run_until_idle();
      },
      | other => {
        return Err(io::Error::other(format!("unexpected function_ref action `{other}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FunctionRefDriver {
  type State = FunctionRefState;

  fn config() -> quint_connect::Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_mbt() {
  let driver = FunctionRefDriver::default();
  let immediate_hits = Arc::clone(&driver.immediate_ended_watch_hits);
  run_mbt("function_ref_mbt", SPEC, None, "0x2a05", 120, 30, driver);
  if env::var("QUINT_SEED").is_err() {
    assert!(
      immediate_hits.load(Ordering::SeqCst) > 0,
      "WatchByRef must exercise immediate Terminated notice on an already-ended ref"
    );
  }
}

// #637: replays `stoppingStep`, which keeps to references, watches, and the
// stepped stop of a parent, so that a termination callback stopping a
// sibling the stop has not reached yet, and a callback that fails, both come
// up in the traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_stepped_stop_mbt() {
  run_mbt_with_step(
    "function_ref_stepped_stop_mbt",
    SPEC,
    "stoppingStep",
    "0x637",
    200,
    30,
    FunctionRefDriver::default(),
  );
}

fn named_run(run: &str) -> Config<TestConfig> {
  Config {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: run.to_string(),
      max_samples: Some(1),
      seed: NAMED_RUN_SEED.to_string(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn removing_a_ref_releases_only_its_owned_key() {
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_run(REMOVAL_RUN)), FunctionRefDriver::default())
    } else {
      run_test(FunctionRefDriver::default(), named_run(REMOVAL_RUN))
    }
  }
  .unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_different_parent_cannot_remove_the_ref() {
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_run(WRONG_PARENT_RUN)), FunctionRefDriver::default())
    } else {
      run_test(FunctionRefDriver::default(), named_run(WRONG_PARENT_RUN))
    }
  }
  .unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_callback_stops_an_unwatched_sibling_once() {
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_run(SIBLING_STOP_RUN)), FunctionRefDriver::default())
    } else {
      run_test(FunctionRefDriver::default(), named_run(SIBLING_STOP_RUN))
    }
  }
  .unwrap();
}

// #578: a failing termination callback is reported as an `Error`, the stop
// finishes, and the failure never reaches the caller.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_failed_callback_is_reported_and_never_escapes() {
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(named_run(FAILED_CALLBACK_RUN)),
        FunctionRefDriver::default(),
      )
    } else {
      run_test(FunctionRefDriver::default(), named_run(FAILED_CALLBACK_RUN))
    }
  }
  .unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn watching_an_ended_ref_registers_until_unwatch() {
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_run(WATCH_ENDED_RUN)), FunctionRefDriver::default())
    } else {
      run_test(FunctionRefDriver::default(), named_run(WATCH_ENDED_RUN))
    }
  }
  .unwrap();
}

// #1720: a send from noSender reaches the function as `None`, and its dead
// letter, once the reference has ended, comes from the system's dead letters.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_send_from_no_sender_reaches_the_function_as_none() {
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_run(NO_SENDER_RUN)), FunctionRefDriver::default())
    } else {
      run_test(FunctionRefDriver::default(), named_run(NO_SENDER_RUN))
    }
  }
  .unwrap();
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(named_run(NO_SENDER_DEAD_LETTER_RUN)),
        FunctionRefDriver::default(),
      )
    } else {
      run_test(FunctionRefDriver::default(), named_run(NO_SENDER_DEAD_LETTER_RUN))
    }
  }
  .unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_rejects_each_mutant() {
  assert_rejects_run_mutants::<FunctionRefDriver>(
    SPEC,
    NAMED_RUN_SEED,
    &[
      RunMutant {
        name: "no-registration-for-an-ended-ref",
        from: "watching' = watching.union(Set((w, r))),",
        to: "watching' = if (registered.contains(r)) watching.union(Set((w, r))) else watching,",
        run: WATCH_ENDED_RUN,
        at: "WatchByRef",
        differs: |model, rust| !model.watching.contains(&(0, 1)) && rust.watching.contains(&(0, 1)),
      },
      RunMutant {
        name: "suppress-repeated-watch-of-an-ended-ref",
        from: "terminatedList' = if (registered.contains(r)) terminatedList else terminatedList.append((w, r)),",
        to: "terminatedList' = if (registered.contains(r) or watching.contains((w, r)))\n      terminatedList else terminatedList.append((w, r)),",
        run: WATCH_ENDED_RUN,
        at: "WatchByRef",
        differs: |model, rust| {
          model.watching == rust.watching
            && model.terminated_list.0.get(&(0, 1)) == Some(&1)
            && rust.terminated_list.0.get(&(0, 1)) == Some(&2)
        },
      },
      RunMutant {
        name: "wrong-parent-removes-the-ref",
        from: "lastAction' = RejectWrongParent({ r: r }),\n    keepRefVars,",
        to: "lastAction' = RejectWrongParent({ r: r }),\n    endRefs(Set(r), ownedKeys.filter(p => p._1 != r)),",
        run: WRONG_PARENT_RUN,
        at: "RejectWrongParent",
        differs: |model, rust| {
          model.registered.is_empty()
            && rust.registered == BTreeSet::from([0])
            && model.owned_keys.is_empty()
            && rust.owned_keys == BTreeSet::from([(0, 2)])
        },
      },
      RunMutant {
        name: "orphan-refs",
        from: "action stopActor(a: int): bool = all {",
        to: "action stopActor(a: int): bool = stopActorBugOrphan(a)\n  action stopActorFixed(a: int): bool = all {",
        run: "parentStopEndsRefsThroughTheChainTest",
        at: "StopActor",
        differs: |model, rust| model.registered.contains(&0) && !rust.registered.contains(&0),
      },
      RunMutant {
        name: "runs-ended",
        from: SEND_TO,
        to: "action sendTo(r: int, fromNoSender: bool): bool = sendToBugRunsEnded(r)",
        run: "sendToRunsOnlyWhileRegisteredTest",
        at: "SendTo",
        differs: |model, rust| model.forwarded == 2 && rust.forwarded == 1,
      },
      RunMutant {
        name: "no-sender-as-a-stand-in",
        from: SEND_TO,
        to: NO_SENDER_AS_A_STAND_IN,
        run: NO_SENDER_RUN,
        at: "SendTo",
        differs: |model, rust| model.none_seen == 0 && rust.none_seen == 1,
      },
      RunMutant {
        name: "no-sender-dead-letter-from-a-stand-in",
        from: SEND_TO,
        to: NO_SENDER_AS_A_STAND_IN,
        run: NO_SENDER_DEAD_LETTER_RUN,
        at: "SendTo",
        differs: |model, rust| {
          model.dead_messages == 1
            && rust.dead_messages == 1
            && model.dead_from_dead_letters == 0
            && rust.dead_from_dead_letters == 1
        },
      },
      RunMutant {
        name: "double-notify",
        from: "removeRefWithKeys(r, ownedKeys.filter(p => p._1 != r))",
        to: "removeRefBugDoubleNotify(r)",
        run: "removalNotifiesWatchersExactlyOnceTest",
        at: "RemoveRef",
        differs: |model, rust| {
          model.terminated_list.0.get(&(PROBE_ID, 0)) == Some(&2)
            && rust.terminated_list.0.get(&(PROBE_ID, 0)) == Some(&1)
        },
      },
      RunMutant {
        name: "auto-unwatch",
        from: "removeRefWithKeys(r, ownedKeys.filter(p => p._1 != r))",
        to: "removeRefBugAutoUnwatch(r)",
        run: "watchingSurvivesTheNoticeUntilUnwatchTest",
        at: "RemoveRef",
        differs: |model, rust| !model.watching.contains(&(0, 1)) && rust.watching.contains(&(0, 1)),
      },
      RunMutant {
        name: "keeps-owned-key",
        from: "removeRefWithKeys(r, ownedKeys.filter(p => p._1 != r))",
        to: "removeRefBugKeepsOwnedKey(r)",
        run: REMOVAL_RUN,
        at: "RemoveRef",
        differs: |model, rust| {
          model.registered == rust.registered
            && model.owned_keys == BTreeSet::from([(0, 2), (1, 1)])
            && rust.owned_keys == BTreeSet::from([(1, 1)])
        },
      },
    ],
    FunctionRefDriver::default,
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_stepped_stop_rejects_each_mutant() {
  assert_rejects_run_mutants::<FunctionRefDriver>(
    SPEC,
    NAMED_RUN_SEED,
    &[
      RunMutant {
        name: "ends-sibling-twice",
        from: "action stopNextRef: bool = all {",
        to: "action stopNextRef: bool = stopNextRefBugNoClaim\n  action stopNextRefFixed: bool = all {",
        run: SIBLING_STOP_RUN,
        at: "FinishStop",
        differs: |model, rust| model.ended_refs == [0, 1, 1] && rust.ended_refs == [0, 1],
      },
      RunMutant {
        name: "drops-the-failure-unreported",
        from: "action callbackFails: bool = callbackFailsWith(true)",
        to: "action callbackFails: bool = callbackFailsWith(false)",
        run: FAILED_CALLBACK_RUN,
        at: "FinishStop",
        differs: |model, rust| !model.reported && rust.reported,
      },
    ],
    FunctionRefDriver::default,
  );

  // #578: the run raises the failure again to the caller once the stop has
  // ended, as the defect did; the implementation only reports it.
  rejected_as_named(
    "rethrows-the-callback-failure",
    FunctionRefDriver::default(),
    Some("Escape"),
    |model, rust| model.escaped && !rust.escaped,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(
          env!("CARGO_MANIFEST_DIR"),
          &(named_run("bugAFailedCallbackEscapesToTheCallerTest")),
          observed,
        )
      } else {
        run_test(observed, named_run("bugAFailedCallbackEscapesToTheCallerTest"))
      }
    },
  )
  .unwrap();
}
