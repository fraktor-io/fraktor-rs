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

//! Replays runs of `specs/death_watch.qnt` on the executor (#739).
//!
//! The traces come from `tests/death_watch_traces.json`, written by
//! `scripts/quint_run_fixtures.py`; each state keeps the action that led to
//! it. Actors `p`, its child `c`, watcher `w`, stopped actor `x`, and
//! dead letters `d` belong to the first executor. Actor `o` belongs to the
//! second. Watch, unwatch, spawn, and stop use the executor. Failed messages
//! run through supervision, with a two-restart limit for `c`.
//!
//! Most runs compare quiescent executor turns. A run can suspend a watcher's
//! normal mailbox while its system messages still run. The UID clash runs
//! also keep a watcher mailbox run aside until the model delivers the old
//! child's system notification. The replay compares the number of pending
//! notices and records the target generation of each delivered `Terminated`.

use crate::kernel::dispatch::calling_thread::ManualExecutor;
use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  string::{String, ToString},
  vec::Vec,
};
use std::{format, sync::Mutex};

use serde::Deserialize;

use super::{catching_executor, death_watch_executor, run_popped_task};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dead_letter::{AnyDeadLetter, DeadLetter, SuppressedDeadLetter},
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{
    calling_thread::{ManualTask, ReadyTask},
    mailbox::Mailbox,
    SystemMessage,
  },
  event::{EventClass, EventStreamBus},
  executor::{actor_cell::WatchKey, ActorCell, Executor},
  message::Message,
  sync::Arc,
  tests::assert_all_rejected,
};

// Only the parent can observe whether the terminated child incarnation has been removed.
type Delivered = Vec<(String, String, Option<bool>, u32)>;

#[derive(Debug, Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Debug, Deserialize)]
struct DeadEvent {
  tag: String,
  value: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  phase: BTreeMap<String, Tag>,
  watching: BTreeMap<String, BTreeSet<String>>,
  child_held: bool,
  child_restarts: usize,
  normal: BTreeMap<String, usize>,
  delivered: Vec<(String, String, bool, u32)>,
  dead_letters: Vec<DeadEvent>,
}

// Written by scripts/quint_run_fixtures.py. A mutant's fixture holds only
// some of the runs.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  closed_watch_witness_test: Vec<Step>,
  parent_t4_witness_test: Vec<Step>,
  parent_not_watching_witness_test: Vec<Step>,
  cross_system_watch_witness_test: Vec<Step>,
  pre_restart_witness_test: Vec<Step>,
  uid_clash_recreated_child_is_watched_afresh_test: Vec<Step>,
  uid_clash_pre_restart_witness_test: Vec<Step>,
  external_dwn_ignored_when_not_watching_test: Vec<Step>,
  unwatch_rewatch_witness_test: Vec<Step>,
  external_watcher_notified_on_stop_test: Vec<Step>,
  external_dwn_ignored_while_terminated_queued_test: Vec<Step>,
  restart_silent_until_retry_limit_test: Vec<Step>,
  supervisor_restart_silent_until_retry_limit_test: Vec<Step>,
  recreated_child_terminates_test: Vec<Step>,
  queued_child_incarnations_both_deliver_test: Vec<Step>,
  queued_child_incarnations_unwatch_old_test: Vec<Step>,
  watch_dead_letters_silent_test: Vec<Step>,
  ignore_dwn_if_not_watching_test: Vec<Step>,
  foreign_watch_answered_as_closed_test: Vec<Step>,
  pre_restart_keeps_watch_test: Vec<Step>,
  ignore_uid_on_dwn_test: Vec<Step>,
  drop_external_watchers_on_stop_test: Vec<Step>,
  external_dwn_when_not_watching_test: Vec<Step>,
  deliver_external_dwn_while_terminated_queued_test: Vec<Step>,
  drop_terminated_on_deliver_dwn_test: Vec<Step>,
  restart_child_notifies_test: Vec<Step>,
  supervisor_restart_limit_drop_terminated_test: Vec<Step>,
  receive_terminated_by_name_test: Vec<Step>,
  dead_letters_watch_answer_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the death watch traces")
  }

  fn runs(self) -> Vec<(&'static str, Vec<Step>)> {
    [
      ("closedWatchWitnessTest", self.closed_watch_witness_test),
      ("parentT4WitnessTest", self.parent_t4_witness_test),
      ("parentNotWatchingWitnessTest", self.parent_not_watching_witness_test),
      ("crossSystemWatchWitnessTest", self.cross_system_watch_witness_test),
      ("preRestartWitnessTest", self.pre_restart_witness_test),
      ("uidClashRecreatedChildIsWatchedAfreshTest", self.uid_clash_recreated_child_is_watched_afresh_test),
      ("uidClashPreRestartWitnessTest", self.uid_clash_pre_restart_witness_test),
      ("externalDwnIgnoredWhenNotWatchingTest", self.external_dwn_ignored_when_not_watching_test),
      ("unwatchRewatchWitnessTest", self.unwatch_rewatch_witness_test),
      ("externalWatcherNotifiedOnStopTest", self.external_watcher_notified_on_stop_test),
      ("externalDwnIgnoredWhileTerminatedQueuedTest", self.external_dwn_ignored_while_terminated_queued_test),
      ("restartSilentUntilRetryLimitTest", self.restart_silent_until_retry_limit_test),
      ("supervisorRestartSilentUntilRetryLimitTest", self.supervisor_restart_silent_until_retry_limit_test),
      ("recreatedChildTerminatesTest", self.recreated_child_terminates_test),
      ("queuedChildIncarnationsBothDeliverTest", self.queued_child_incarnations_both_deliver_test),
      ("queuedChildIncarnationsUnwatchOldTest", self.queued_child_incarnations_unwatch_old_test),
      ("watchDeadLettersSilentTest", self.watch_dead_letters_silent_test),
      ("ignoreDwnIfNotWatchingTest", self.ignore_dwn_if_not_watching_test),
      ("foreignWatchAnsweredAsClosedTest", self.foreign_watch_answered_as_closed_test),
      ("preRestartKeepsWatchTest", self.pre_restart_keeps_watch_test),
      ("ignoreUidOnDwnTest", self.ignore_uid_on_dwn_test),
      ("dropExternalWatchersOnStopTest", self.drop_external_watchers_on_stop_test),
      ("externalDwnWhenNotWatchingTest", self.external_dwn_when_not_watching_test),
      ("deliverExternalDwnWhileTerminatedQueuedTest", self.deliver_external_dwn_while_terminated_queued_test),
      ("dropTerminatedOnDeliverDwnTest", self.drop_terminated_on_deliver_dwn_test),
      ("restartChildNotifiesTest", self.restart_child_notifies_test),
      ("supervisorRestartLimitDropTerminatedTest", self.supervisor_restart_limit_drop_terminated_test),
      ("receiveTerminatedByNameTest", self.receive_terminated_by_name_test),
      ("deadLettersWatchAnswerTest", self.dead_letters_watch_answer_test),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

const CELLS: [&str; 4] = ["p", "c", "w", "o"];

/// What the replay compares.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  closed: BTreeSet<String>,
  watching: BTreeMap<String, BTreeSet<String>>,
  child_held: bool,
  child_restarts: usize,
  queued_terminated: BTreeMap<String, usize>,
  delivered: Delivered,
  dead_letters: Vec<String>,
}

impl Observed {
  fn of_model(step: &Step) -> Self {
    let live = |cell: &&str| step.phase.get(*cell).is_some_and(|phase| phase.tag != "Closed");
    Self {
      closed: CELLS.iter().filter(|cell| !live(cell)).map(|cell| cell.to_string()).collect(),
      watching: CELLS
        .iter()
        .filter(|cell| live(cell))
        .map(|cell| (cell.to_string(), step.watching.get(*cell).cloned().unwrap_or_default()))
        .collect(),
      child_held: step.child_held,
      child_restarts: step.child_restarts,
      queued_terminated: CELLS
        .iter()
        .filter(|cell| live(cell))
        .map(|cell| (cell.to_string(), step.normal.get(*cell).copied().unwrap_or(0)))
        .collect(),
      delivered: step
        .delivered
        .iter()
        .map(|(watcher, watchee, freed, uid)| {
          let child_freed = (watcher == "p" && watchee == "c").then_some(*freed);
          (watcher.clone(), watchee.clone(), child_freed, *uid)
        })
        .collect(),
      dead_letters: step.dead_letters.iter().map(|event| format!("{}({})", event.tag, event.value)).collect(),
    }
  }

  fn received(&self, watcher: &str, watchee: &str, uid: u32) -> bool {
    self.delivered.iter().any(|(by, of, _, generation)| by == watcher && of == watchee && *generation == uid)
  }

  /// Number of queued normal messages (pending `Terminated`) in `watcher`.
  fn queued(&self, watcher: &str) -> usize {
    self.queued_terminated.get(watcher).copied().unwrap_or(0)
  }
}

/// The first state at which a replay differs from its model.
#[derive(Debug)]
struct Divergence {
  run: String,
  index: usize,
  action: String,
  model: Observed,
  executor: Observed,
}

impl Divergence {
  fn describe(&self) -> String {
    format!(
      "{}, state {} after {}: model {:?}, executor {:?}",
      self.run, self.index, self.action, self.model, self.executor
    )
  }
}

#[derive(Default)]
struct ActorEvents {
  names: BTreeMap<WatchKey, (&'static str, u32)>,
  delivered: Delivered,
  child_restarts: usize,
}

/// A cell of the model: records each `Terminated` it receives.
struct Cell {
  name: &'static str,
  events: Arc<Mutex<ActorEvents>>,
}

const FAIL: &str = "fail";

impl Actor for Cell {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != FAIL, "{} fails (expected)", self.name);
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let target = terminated.target().watch_key();
      let child_freed = (self.name == "p").then(|| context.child("c").is_none_or(|child| child.watch_key() != target));
      let mut events = self.events.lock().unwrap();
      let (watchee, uid) = events.names.get(&target).copied().unwrap_or(("unknown", 0));
      let freed = child_freed.filter(|_| watchee == "c");
      events.delivered.push((self.name.to_string(), watchee.to_string(), freed, uid));
    }
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    if self.name == "c" {
      self.events.lock().unwrap().child_restarts += 1;
    }
    Ok(())
  }
}

fn cell(name: &'static str, events: &Arc<Mutex<ActorEvents>>) -> Props {
  let events = events.clone();
  Props::new(move || Cell { name, events: events.clone() })
}

/// The kind of a dead letter, in the model's words.
fn dead_letter_kind(message: &Message) -> String {
  let event = AnyDeadLetter::from_message(message).expect("subscribed to both dead letter classes");
  let kind = match event.message().downcast_ref::<SystemMessage>() {
    | Some(SystemMessage::Watch { .. }) => "Watch",
    | Some(SystemMessage::Unwatch { .. }) => "Unwatch",
    | Some(SystemMessage::DeathWatchNotification { .. }) => "DWN",
    | Some(_) => "System",
    | None if event.message().downcast_ref::<Terminated>().is_some() => "DWN",
    | None => "Message",
  };
  let class = if matches!(event, AnyDeadLetter::Suppressed(_)) { "Suppressed" } else { "Dead" };
  format!("{class}({kind})")
}

struct World {
  executor: Executor,
  other: Executor,
  _bus: EventStreamBus,
  refs: BTreeMap<&'static str, ActorRef>,
  children: Vec<ActorRef>,
  events: Arc<Mutex<ActorEvents>>,
  dead_letters: Arc<Mutex<Vec<String>>>,
  defer_watcher: bool,
  held_watcher_run: Option<ReadyTask<ActorCell>>,
}

impl World {
  fn new() -> Self {
    let executor = catching_executor("DeathWatch");
    let other = death_watch_executor();
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());
    other.set_dead_letter_bus(bus.downgrade());
    let events = Arc::<Mutex<ActorEvents>>::default();
    let p = executor.try_spawn_user(cell("p", &events), Some("p")).unwrap();
    let c = executor.spawn_child(&p, cell("c", &events), Some("c"), SupervisorStrategy::one_for_one(2));
    let w = executor.try_spawn_user(cell("w", &events), Some("w")).unwrap();
    let x = executor.try_spawn_user(cell("x", &events), Some("x")).unwrap();
    let o = other.try_spawn_user(cell("o", &events), Some("o")).unwrap();
    executor.run_until_idle();
    other.run_until_idle();
    executor.stop(&x);
    executor.run_until_idle();
    let d = executor.dead_letters();
    let children = Vec::from([c.clone()]);
    let refs: BTreeMap<_, _> = [("p", p), ("c", c), ("w", w), ("x", x), ("d", d), ("o", o)].into_iter().collect();
    events.lock().unwrap().names.extend(refs.iter().map(|(name, actor)| (actor.watch_key(), (*name, 1))));

    let dead_letters = Arc::new(Mutex::new(Vec::new()));
    let collector = executor.function_ref("deathWatchDeadLetters", {
      let dead_letters = dead_letters.clone();
      move |_: Option<&ActorRef>, message: Message| dead_letters.lock().unwrap().push(dead_letter_kind(&message))
    });
    bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
    Self {
      executor,
      other,
      _bus: bus,
      refs,
      children,
      events,
      dead_letters,
      defer_watcher: false,
      held_watcher_run: None,
    }
  }

  /// The executor of the actor system `name` is in.
  fn executor_of(&self, name: &str) -> &Executor {
    if name == "o" {
      &self.other
    } else {
      &self.executor
    }
  }

  /// Runs both executors, keeping the deferred watcher run aside. A message
  /// between the systems is handled in the next round; the longest chain the
  /// model drives is a `Watch` to the other system and its notice back.
  fn settle(&mut self) {
    for _ in 0..3 {
      if self.defer_watcher {
        self.settle_with_watcher_deferred();
      } else {
        self.executor.run_until_idle();
      }
      self.other.run_until_idle();
    }
  }

  fn settle_with_watcher_deferred(&mut self) {
    let mailbox = self.executor.mailbox_of(self.actor("w")).expect("watcher mailbox");
    Executor::lend(&self.executor, |executor| loop {
      let polled = executor.take_one_from_boundary();
      let Some(task) = ManualExecutor::pop(&executor.manual) else {
        if polled {
          continue;
        }
        break;
      };
      if matches!(&*task.0, ManualTask::Run(run) if run.is_for(&mailbox)) {
        assert!(self.held_watcher_run.replace(task).is_none(), "one run owns the scheduled watcher mailbox");
      } else {
        run_popped_task(executor, task);
      }
    });
  }

  fn deliver_deferred_notice(&mut self) {
    let watcher = self.actor("w").clone();
    let old = self.children[0].clone();
    let new = self.actor("c").clone();
    let mailbox = self.executor.mailbox_of(&watcher).expect("watcher mailbox");
    assert!(
      matches!(mailbox.queued_system_messages().as_slice(),
        [SystemMessage::DeathWatchNotification { actor, .. }] if actor.watch_key() == old.watch_key()),
      "the old child's actual stop notification must still be waiting"
    );
    assert_eq!(old.path(), new.path(), "the two incarnations share a path");
    assert_ne!(old.uid(), new.uid(), "the recreated child has its own UID");
    assert!(!self.executor.is_watching(&watcher, &old), "old watch must have been removed before delivery");
    assert!(self.executor.is_watching(&watcher, &new), "new incarnation must be watched before delivery");

    self.defer_watcher = false;
    let task = self.held_watcher_run.take().expect("watcher run was deferred");
    Executor::lend(&self.executor, |executor| run_popped_task(executor, task));
    self.settle();
    assert!(!mailbox.has_system_messages(), "the watcher handled the deferred notification");
    assert!(self.executor.is_watching(&watcher, &new), "the old notice must leave the new incarnation watched");
    assert!(!self.executor.is_watching(&watcher, &old), "the old notice must not restore the old watch");
  }

  fn actor(&self, name: &str) -> &ActorRef {
    self.refs.get(name).unwrap_or_else(|| panic!("no actor {name}"))
  }

  fn recreate_child(&mut self) {
    let child = self.executor.spawn_child(
      self.actor("p"),
      cell("c", &self.events),
      Some("c"),
      SupervisorStrategy::one_for_one(2),
    );
    self.children.push(child.clone());
    let uid = u32::try_from(self.children.len()).expect("child UID fits in u32");
    let key = child.watch_key();
    self.refs.insert("c", child);
    let mut events = self.events.lock().unwrap();
    assert!(events.names.insert(key, ("c", uid)).is_none(), "new child reuses an ActorRef key");
    events.child_restarts = 0;
  }

  /// The quoted names in an action, as in `watch("w", "x")`.
  fn arguments(action: &str) -> Vec<&str> {
    action.split('"').skip(1).step_by(2).collect()
  }

  fn suspend_normal(&self, name: &str) {
    let mailbox = self.executor_of(name).mailbox_of(self.actor(name)).expect("live cell has a mailbox");
    assert!(mailbox.suspend(), "{name} mailbox suspends");
  }

  fn resume_normal(&mut self, name: &str) {
    let mailbox = self.executor_of(name).mailbox_of(self.actor(name)).expect("live cell has a mailbox");
    assert!(mailbox.resume(), "{name} mailbox resumes");
    Mailbox::schedule(&mailbox);
    self.settle();
  }

  /// Drives one input of the model. Returns false for an action the executor
  /// takes by itself.
  fn drive(&mut self, action: &str) -> bool {
    let args = Self::arguments(action);
    match action.split('(').next().unwrap_or(action) {
      | "watch" | "watchForeignClosedFault" => {
        self.executor_of(args[0]).in_context_of(self.actor(args[0]), |context| {
          context.watch(self.actor(args[1])).expect("a first watch is accepted");
        });
      },
      | "unwatch" => {
        let target = if args[1] == "c" {
          let (_, uid) = action.rsplit_once(", ").expect("unwatch has a UID argument");
          let uid = uid.trim_end_matches(')').parse::<usize>().expect("child UID is a positive integer");
          &self.children[uid - 1]
        } else {
          self.actor(args[1])
        };
        self.executor_of(args[0]).in_context_of(self.actor(args[0]), |context| {
          context.unwatch(target);
        });
      },
      | "beginStop" => self.executor_of(args[0]).stop(self.actor(args[0])),
      | "restart" | "restartKeepWatchFault" => self.actor(args[0]).tell(FAIL, self.actor("d").clone()),
      | "failChild" | "restartChildNotifiesFault" => self.actor("c").tell(FAIL, self.actor("d").clone()),
      | "injectExternalDWN" => {
        self.actor(args[0]).send_death_watch_notification(self.actor(args[1]), true, false);
      },
      | "recreateChild" => self.recreate_child(),
      | "init"
      | "deliverWatch"
      | "deliverUnwatch"
      | "deliverDWN"
      | "deliverDwnIgnoreIfNotWatchingFault"
      | "deliverDwnWhenNotWatchingFault"
      | "deliverDwnDropTerminatedFault"
      | "deliverDwnIgnoreUidFault"
      | "receiveTerminated"
      | "receiveTerminatedByNameFault"
      | "finishStop"
      | "finishStopDropExternalWatchersFault"
      | "routeClosed"
      | "routeDeadLettersWatchAnswerFault" => return false,
      | other => panic!("unknown death watch action {other}"),
    }
    self.settle();
    true
  }

  fn observe(&self) -> Observed {
    let closed: BTreeSet<String> = CELLS
      .iter()
      .filter(|cell| self.executor_of(cell).is_actor_terminated(self.actor(cell)))
      .map(|c| c.to_string())
      .collect();
    let watching = CELLS
      .iter()
      .filter(|cell| !closed.contains(**cell))
      .map(|cell| {
        let watched = self
          .refs
          .iter()
          .chain(self.children.iter().rev().skip(1).map(|actor| (&"c", actor)))
          .filter(|(_, target)| self.executor_of(cell).is_watching(self.actor(cell), target))
          .map(|(name, _)| name.to_string())
          .collect();
        (cell.to_string(), watched)
      })
      .collect();
    let queued_terminated = CELLS
      .iter()
      .filter(|cell| !closed.contains(**cell))
      .map(|cell| {
        let queued =
          self.executor_of(cell).mailbox_of(self.actor(cell)).map_or(0, |mailbox| mailbox.number_of_messages());
        (cell.to_string(), queued)
      })
      .collect();
    let child_held = self.executor.child_of(self.actor("p"), "c").is_some();
    let events = self.events.lock().unwrap();
    Observed {
      closed,
      watching,
      child_held,
      child_restarts: events.child_restarts,
      queued_terminated,
      delivered: events.delivered.clone(),
      dead_letters: self.dead_letters.lock().unwrap().clone(),
    }
  }
}

fn is_input(action: &str) -> bool {
  [
    "watch(",
    "watchForeignClosedFault(",
    "unwatch(",
    "beginStop(",
    "restart(",
    "restartKeepWatchFault(",
    "failChild",
    "restartChildNotifiesFault",
    "recreateChild",
    "injectExternalDWN(",
  ]
  .iter()
  .any(|input| action.starts_with(input))
}

/// If the input at `index` is followed by `deliverDWN(actor)` that leaves a
/// queued normal `Terminated` without running `receiveTerminated(actor)` before
/// the next input (or end of run), returns `Some(actor)` so the replay suspends
/// `actor`'s normal mailbox and compares `queued_terminated` (#1916).
fn suspended_watcher_for(steps: &[Step], index: usize) -> Option<&str> {
  if !is_input(&steps[index].action) {
    return None;
  }
  let end = steps[index + 1..].iter().position(|s| is_input(&s.action)).map_or(steps.len(), |o| index + 1 + o);
  let last = &steps[end - 1];
  CELLS.into_iter().find(|cell| last.normal.get(*cell).copied().unwrap_or(0) > 0)
}

fn receives_terminated(step: &Step, watcher: &str) -> bool {
  let action = &step.action;
  (action.starts_with("receiveTerminated(") || action.starts_with("receiveTerminatedByNameFault("))
    && World::arguments(action).first() == Some(&watcher)
}

/// Replays one run and returns the first point where the executors and the
/// model differ. Model steps between inputs are observed together, including
/// the child's stop and the parent's cleanup. The UID clash runs also
/// compare immediately before and after the watcher handles the old notice.
fn replay(run: &str, steps: &[Step]) -> Result<(), Box<Divergence>> {
  let stepped = matches!(run, "uidClashPreRestartWitnessTest" | "ignoreUidOnDwnTest");
  let release =
    |step: &Step| stepped && matches!(step.action.as_str(), r#"deliverDWN("w")"# | r#"deliverDwnIgnoreUidFault("w")"#);
  let mut world = World::new();
  let mut suspended: Option<&str> = None;
  for (index, step) in steps.iter().enumerate() {
    if stepped && step.action == r#"restart("p")"# {
      world.defer_watcher = true;
    }
    if release(step) {
      world.suspend_normal("w");
      world.deliver_deferred_notice();
      suspended = Some("w");
    } else if !stepped && suspended.is_none() {
      if let Some(watcher) = suspended_watcher_for(steps, index) {
        world.suspend_normal(watcher);
        suspended = Some(watcher);
      }
    }
    let driven = world.drive(&step.action);
    assert_eq!(driven, is_input(&step.action), "{run}: {} is an input exactly when it is driven", step.action);
    if let Some(watcher) = suspended {
      if receives_terminated(step, watcher) {
        world.resume_normal(watcher);
        suspended = None;
      }
    }
    let next_resumes =
      suspended.is_some_and(|watcher| steps.get(index + 1).is_some_and(|next| receives_terminated(next, watcher)));
    if !next_resumes && steps.get(index + 1).is_some_and(|next| !is_input(&next.action) && !release(next)) {
      continue;
    }
    let model = Observed::of_model(step);
    let executor = world.observe();
    if executor != model {
      return Err(Box::new(Divergence { run: run.to_string(), index, action: step.action.clone(), model, executor }));
    }
  }
  Ok(())
}

#[test]
fn death_watch_runs_replay_on_the_executor() {
  let runs = Traces::load(include_str!("../../../../bundle/tests/death_watch_traces.json")).runs();
  assert_eq!(runs.len(), 17, "every replayed run is in the fixture");
  for (run, steps) in runs {
    replay(run, &steps).unwrap_or_else(|divergence| panic!("{}", divergence.describe()));
  }
}

#[test]
fn death_watch_replay_rejects_supervisor_delivery_before_child_cleanup() {
  let traces = Traces::load(include_str!("../../../../bundle/tests/death_watch_traces.json"));
  let mut steps = traces.supervisor_restart_silent_until_retry_limit_test;
  let delivery = steps.last_mut().unwrap();
  assert_eq!(delivery.action, r#"receiveTerminated("p")"#);
  assert!(delivery.delivered[0].2);
  delivery.delivered[0].2 = false;
  let divergence = replay("supervisorRestartSilentUntilRetryLimitTest", &steps).unwrap_err();
  assert_eq!(divergence.index, steps.len() - 1);
  assert_eq!(divergence.model.delivered[0].2, Some(false));
  assert_eq!(divergence.executor.delivered[0].2, Some(true));
}

/// A run of a broken mode of the model, which the executors must reject at
/// the state after `at`, where `differs(model, executor)` holds. A rejection
/// anywhere else does not show that the executors keep the rule the mode
/// breaks (#969).
struct Control {
  name: &'static str,
  traces: &'static str,
  at: &'static str,
  differs: fn(&Observed, &Observed) -> bool,
}

impl Control {
  fn verdict(&self) -> Result<(), String> {
    let runs = Traces::load(self.traces).runs();
    let [(run, steps)] = runs.as_slice() else {
      return Err(format!("{}: expected one run in the fixture, got {}", self.name, runs.len()));
    };
    match replay(run, steps) {
      | Err(divergence) if divergence.action == self.at && (self.differs)(&divergence.model, &divergence.executor) => {
        Ok(())
      },
      | Err(divergence) => Err(format!(
        "{}: expected a rejection after {} on the difference it names, got {}",
        self.name,
        self.at,
        divergence.describe()
      )),
      | Ok(()) => Err(format!("{}: expected a rejection after {}, but {run} replayed", self.name, self.at)),
    }
  }
}

#[test]
fn death_watch_replay_rejects_the_broken_modes_as_named() {
  let controls = [
    // A parent that does not watch its child and skips the child's notice
    // keeps the child's name; the executor frees it.
    Control {
      name: "ignore_dwn_if_not_watching",
      traces: include_str!("../../../../bundle/tests/death_watch_ignore_dwn_if_not_watching_traces.json"),
      at: r#"deliverDwnIgnoreIfNotWatchingFault("p")"#,
      differs: |model, executor| model.child_held && !executor.child_held,
    },
    // Before #449 a watch of a cell of another system was answered as from
    // a closed target; the executors tell `w` nothing while `o` is alive.
    Control {
      name: "foreign_watch",
      traces: include_str!("../../../../bundle/tests/death_watch_foreign_watch_traces.json"),
      at: r#"receiveTerminated("w")"#,
      differs: |model, executor| model.received("w", "o", 1) && !executor.received("w", "o", 1),
    },
    // Before #400 the default pre_restart stopped a watched child without
    // unwatching it; the restarted parent gets no Terminated of that child.
    Control {
      name: "no_unwatch",
      traces: include_str!("../../../../bundle/tests/death_watch_no_unwatch_traces.json"),
      at: r#"receiveTerminated("p")"#,
      differs: |model, executor| model.received("p", "c", 1) && !executor.received("p", "c", 1),
    },
  ];
  assert_all_rejected(controls.iter().map(Control::verdict));
}

#[test]
fn death_watch_replay_rejects_drop_external_watchers_on_stop() {
  // Before #1166 finishStop omitted DWN to external watchers; the executor
  // delivers Terminated("c") to external watcher "w".
  let control = Control {
    name: "drop_external_watchers_on_stop",
    traces: include_str!("../../../../bundle/tests/death_watch_drop_external_watchers_on_stop_traces.json"),
    at: r#"deliverDWN("w")"#,
    differs: |model, executor| !model.received("w", "c", 1) && executor.received("w", "c", 1),
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_external_dwn_when_not_watching() {
  // Direct external DWN to a non-watching actor must not enqueue Terminated
  // (#1309, #1792); the executor ignores it.
  let control = Control {
    name: "external_dwn_when_not_watching",
    traces: include_str!("../../../../bundle/tests/death_watch_external_dwn_when_not_watching_traces.json"),
    at: r#"receiveTerminated("w")"#,
    differs: |model, executor| model.received("w", "x", 1) && !executor.received("w", "x", 1),
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_deliver_external_dwn_while_terminated_queued() {
  // External DWN while a prior Terminated is already queued in `w`'s normal
  // mailbox must not enqueue a second Terminated (#1916); the executor keeps
  // `queued_terminated["w"] == 1`, rejecting the mutant that enqueues 2.
  let control = Control {
    name: "deliver_external_dwn_while_terminated_queued",
    traces: include_str!(
      "../../../../bundle/tests/death_watch_deliver_external_dwn_while_terminated_queued_traces.json"
    ),
    at: r#"deliverDwnWhenNotWatchingFault("w")"#,
    differs: |model, executor| model.queued("w") == 2 && executor.queued("w") == 1,
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_drop_terminated_on_deliver_dwn() {
  // #1922 (EARS-DW-017): deliverDWN must enqueue Terminated("c") for watcher
  // "w" when "c" stops; the executor delivers Terminated("c") to "w",
  // rejecting the mutant that drops it on deliverDWN.
  let control = Control {
    name: "drop_terminated_on_deliver_dwn",
    traces: include_str!("../../../../bundle/tests/death_watch_drop_terminated_on_deliver_dwn_traces.json"),
    at: r#"deliverDwnDropTerminatedFault("w")"#,
    differs: |model, executor| !model.received("w", "c", 1) && executor.received("w", "c", 1),
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_notice_on_restart() {
  let control = Control {
    name: "restart_child_notifies",
    traces: include_str!("../../../../bundle/tests/death_watch_restart_child_notifies_traces.json"),
    at: r#"receiveTerminated("w")"#,
    differs: |model, executor| {
      executor.child_restarts == 1 && model.received("w", "c", 1) && !executor.received("w", "c", 1)
    },
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_supervisor_restart_limit_drop_terminated() {
  let control = Control {
    name: "supervisor_restart_limit_drop_terminated",
    traces: include_str!("../../../../bundle/tests/death_watch_supervisor_restart_limit_drop_terminated_traces.json"),
    at: r#"deliverDwnDropTerminatedFault("p")"#,
    differs: |model, executor| {
      !model.child_held
        && !executor.child_held
        && model.child_restarts == 2
        && executor.child_restarts == 2
        && !model.received("p", "c", 1)
        && executor.received("p", "c", 1)
    },
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_consuming_queued_notices_by_name() {
  let control = Control {
    name: "receive_terminated_by_name",
    traces: include_str!("../../../../bundle/tests/death_watch_receive_terminated_by_name_traces.json"),
    at: r#"receiveTerminated("w")"#,
    differs: |model, executor| {
      model.received("w", "c", 1)
        && executor.received("w", "c", 1)
        && !model.received("w", "c", 2)
        && executor.received("w", "c", 2)
    },
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_answering_dead_letters_watch() {
  let control = Control {
    name: "dead_letters_watch_answer",
    traces: include_str!("../../../../bundle/tests/death_watch_dead_letters_watch_answer_traces.json"),
    at: r#"receiveTerminated("w")"#,
    differs: |model, executor| model.received("w", "d", 1) && !executor.received("w", "d", 1),
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_matching_a_stale_notification_by_name() {
  let control = Control {
    name: "ignore_uid_on_dwn",
    traces: include_str!("../../../../bundle/tests/death_watch_ignore_uid_on_dwn_traces.json"),
    at: r#"deliverDwnIgnoreUidFault("w")"#,
    differs: |model, executor| {
      model.queued("w") == 1
        && executor.queued("w") == 0
        && !model.watching["w"].contains("c")
        && executor.watching["w"].contains("c")
    },
  };
  assert_all_rejected([control.verdict()]);
}
