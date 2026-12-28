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

//! Replays the named runs of `../kernel/specs/interface/coordinated_shutdown_watcher_contract.qnt` (#2097)
//! against real `ActorSystem` and `CoordinatedShutdown` instances.
//! The replay drains the dispatcher after stopping the actor, opening a
//! phase or releasing the phase gate. It observes completion at the phase
//! boundary without advancing time to a timeout.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdown, CoordinatedShutdownFuture, CoordinatedShutdownId, ShutdownPhaseConfig, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use std::error;
type TaskResult = Result<(), Box<dyn error::Error + Send + Sync>>;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelTaskSlot {
  #[serde(rename = "SlotEmpty")]
  Empty,
  #[serde(rename = "SlotPending")]
  Pending,
  #[serde(rename = "SlotCancelled")]
  Cancelled,
  #[serde(rename = "SlotExecuted")]
  Executed,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelWatchPhase {
  #[serde(rename = "PhaseEarly")]
  Early,
  #[serde(rename = "PhaseLate")]
  Late,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelWatchTask {
  registered: bool,
  phase: ModelWatchPhase,
  has_stop_msg: bool,
  started: bool,
  done: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelWatcherState {
  t1: ModelTaskSlot,
  t2: ModelTaskSlot,
  t3: ModelTaskSlot,
  duplicate_phase_ran: bool,
  duplicate_executions: i64,
  system_terminated: bool,
  extension_accessed: bool,
  extension_access_failed: bool,
  actor_alive: bool,
  w1: ModelWatchTask,
  w2: ModelWatchTask,
  early_phase_ran: bool,
  late_phase_ran: bool,
  stop_messages_sent: i64,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  ws: ModelWatcherState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct PositiveTraces {
  re_register_same_task_and_cancel_one_test: Vec<Step>,
  access_extension_after_termination_test: Vec<Step>,
  actor_termination_without_stop_msg_test: Vec<Step>,
  actor_termination_already_stopped_test: Vec<Step>,
  watch_same_actor_twice_in_same_phase_test: Vec<Step>,
  watch_same_actor_twice_in_different_phases_test: Vec<Step>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct NegativeTraces {
  deduplicate_by_name_breaks_invariant_test: Vec<Step>,
  fail_extension_after_termination_breaks_invariant_test: Vec<Step>,
  always_send_stop_msg_breaks_invariant_test: Vec<Step>,
  premature_watch_complete_breaks_invariant_test: Vec<Step>,
  ignore_second_watch_breaks_invariant_test: Vec<Step>,
  skip_early_phase_wait_breaks_invariant_test: Vec<Step>,
  wait_after_known_termination_breaks_invariant_test: Vec<Step>,
  wait_for_already_stopped_actor_breaks_invariant_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: ModelWatcherState,
  actual: ModelWatcherState,
}

struct GateState {
  released: bool,
  waker: Option<Waker>,
}

struct GateFuture {
  state: Arc<Mutex<GateState>>,
}

impl Future for GateFuture {
  type Output = TaskResult;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut guard = self.state.lock().unwrap();
    if guard.released {
      Poll::Ready(Ok(()))
    } else {
      guard.waker = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

fn release_gate(gate: &Arc<Mutex<GateState>>) {
  let waker = {
    let mut guard = gate.lock().unwrap();
    guard.released = true;
    guard.waker.take()
  };
  if let Some(w) = waker {
    w.wake();
  }
}

struct WatchedActor {
  stop_messages_sent: Arc<AtomicUsize>,
  alive: Arc<AtomicBool>,
}

impl Actor for WatchedActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.stop_messages_sent.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.alive.store(false, Ordering::SeqCst);
    Ok(())
  }
}

struct WatcherHarness {
  // Duplicate task subsystem (GAP-LC-008).
  dup_system: ActorSystem,
  dup_co: Arc<CoordinatedShutdown>,
  dup_handles: Vec<Arc<dyn Cancellable>>,
  dup_ran_flags: Vec<Arc<AtomicBool>>,
  dup_executions: Arc<AtomicUsize>,
  duplicate_phase_ran: bool,
  // Extension-after-termination subsystem (GAP-LC-010 L651).
  ext_system: ActorSystem,
  extension_accessed: bool,
  extension_access_failed: bool,
  // Actor termination watcher subsystem (GAP-LC-010 L708, L720, L732, L744).
  watch_system: ActorSystem,
  watch_co: Arc<CoordinatedShutdown>,
  watched_actor: ActorRef,
  watched_actor_alive: Arc<AtomicBool>,
  stop_messages_sent: Arc<AtomicUsize>,
  early_gate: Arc<Mutex<GateState>>,
  early_done_flag: Arc<AtomicBool>,
  late_started_flag: Arc<AtomicBool>,
  watch_run_future: Option<CoordinatedShutdownFuture>,
  w1: ModelWatchTask,
  w2: ModelWatchTask,
  early_phase_ran: bool,
}

fn empty_watch_task() -> ModelWatchTask {
  ModelWatchTask { registered: false, phase: ModelWatchPhase::Early, has_stop_msg: false, started: false, done: false }
}

struct WatchSystemParts {
  system: ActorSystem,
  co: Arc<CoordinatedShutdown>,
  early_gate: Arc<Mutex<GateState>>,
  early_done_flag: Arc<AtomicBool>,
  late_started_flag: Arc<AtomicBool>,
}

fn build_watch_system() -> WatchSystemParts {
  let phases = BTreeMap::from([
    ("service-stop".to_owned(), ShutdownPhaseConfig::default()),
    (
      "gate-before-late".to_owned(),
      ShutdownPhaseConfig { depends_on: BTreeSet::from(["service-stop".to_owned()]), ..ShutdownPhaseConfig::default() },
    ),
    (
      "before-actor-system-terminate".to_owned(),
      ShutdownPhaseConfig {
        depends_on: BTreeSet::from(["gate-before-late".to_owned()]),
        ..ShutdownPhaseConfig::default()
      },
    ),
  ]);
  let config = CoordinatedShutdownConfig {
    phases,
    terminate_actor_system: false,
    run_by_actor_system_terminate: false,
    ..CoordinatedShutdownConfig::default()
  };
  let settings = CoordinatedShutdownSettings::try_from(config).unwrap();
  let mut system = ActorSystem::with_setup(
    "watcher-mbt",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let co = system.register_extension(&CoordinatedShutdownId).unwrap();
  let early_gate = Arc::new(Mutex::new(GateState { released: false, waker: None }));
  let early_done_flag = Arc::new(AtomicBool::new(false));
  let late_started_flag = Arc::new(AtomicBool::new(false));
  co.add_task("gate-before-late", "gate", {
    let gate = Arc::clone(&early_gate);
    let done_flag = Arc::clone(&early_done_flag);
    move || {
      done_flag.store(true, Ordering::SeqCst);
      GateFuture { state: Arc::clone(&gate) }
    }
  })
  .unwrap();
  co.add_task("before-actor-system-terminate", "late-observer", {
    let late_started = Arc::clone(&late_started_flag);
    move || {
      late_started.store(true, Ordering::SeqCst);
      async { TaskResult::Ok(()) }
    }
  })
  .unwrap();
  WatchSystemParts { system, co, early_gate, early_done_flag, late_started_flag }
}

fn parse_watch_args(args: &str) -> (ModelWatchPhase, bool) {
  let parts: Vec<&str> = args.split(',').map(str::trim).collect();
  assert_eq!(parts.len(), 2, "expected (phase, bool), got {args}");
  let phase = match parts[0] {
    | "PhaseEarly" => ModelWatchPhase::Early,
    | "PhaseLate" => ModelWatchPhase::Late,
    | other => panic!("unrecognized phase {other}"),
  };
  let send_stop = match parts[1] {
    | "true" => true,
    | "false" => false,
    | other => panic!("unrecognized bool {other}"),
  };
  (phase, send_stop)
}

impl WatcherHarness {
  fn new() -> Self {
    let dup_config = CoordinatedShutdownConfig {
      phases: BTreeMap::from([("a".to_owned(), ShutdownPhaseConfig::default())]),
      terminate_actor_system: false,
      run_by_actor_system_terminate: false,
      ..CoordinatedShutdownConfig::default()
    };
    let dup_settings = CoordinatedShutdownSettings::try_from(dup_config).unwrap();
    let mut dup_system = ActorSystem::with_setup(
      "dup-task-mbt",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(dup_settings),
    );
    let dup_co = dup_system.register_extension(&CoordinatedShutdownId).unwrap();

    let ext_system = ActorSystem::new("ext-after-term-mbt", Arc::new(ChannelBoundary::new()));

    let WatchSystemParts { system: mut watch_system, co: watch_co, early_gate, early_done_flag, late_started_flag } =
      build_watch_system();
    let stop_messages_sent = Arc::new(AtomicUsize::new(0));
    let watched_actor_alive = Arc::new(AtomicBool::new(true));
    let watched_actor = watch_system.actor_of(Props::new({
      let stop_messages_sent = Arc::clone(&stop_messages_sent);
      let alive = Arc::clone(&watched_actor_alive);
      move || WatchedActor { stop_messages_sent: Arc::clone(&stop_messages_sent), alive: Arc::clone(&alive) }
    }));

    Self {
      dup_system,
      dup_co,
      dup_handles: Vec::new(),
      dup_ran_flags: Vec::new(),
      dup_executions: Arc::new(AtomicUsize::new(0)),
      duplicate_phase_ran: false,
      ext_system,
      extension_accessed: false,
      extension_access_failed: false,
      watch_system,
      watch_co,
      watched_actor,
      watched_actor_alive,
      stop_messages_sent,
      early_gate,
      early_done_flag,
      late_started_flag,
      watch_run_future: None,
      w1: empty_watch_task(),
      w2: empty_watch_task(),
      early_phase_ran: false,
    }
  }

  fn slot_state(&self, idx: usize) -> ModelTaskSlot {
    match (self.dup_handles.get(idx), self.dup_ran_flags.get(idx)) {
      | (None, _) => ModelTaskSlot::Empty,
      | (Some(handle), Some(ran)) => {
        if ran.load(Ordering::SeqCst) {
          ModelTaskSlot::Executed
        } else if handle.is_cancelled() {
          ModelTaskSlot::Cancelled
        } else {
          ModelTaskSlot::Pending
        }
      },
      | _ => ModelTaskSlot::Empty,
    }
  }

  fn apply(&mut self, action: &str) {
    if matches!(
      action,
      "init"
        | "initDeduplicateByName"
        | "initFailExtensionAfterTermination"
        | "initAlwaysSendStopMsg"
        | "initPrematureWatchComplete"
        | "initIgnoreSecondWatch"
        | "initSkipEarlyPhaseWait"
        | "initWaitAfterKnownTermination"
        | "initWaitForAlreadyStoppedActor"
    ) {
      return;
    }
    if action == "registerSameNameTask" {
      let ran = Arc::new(AtomicBool::new(false));
      let executions = Arc::clone(&self.dup_executions);
      let handle = self
        .dup_co
        .add_cancellable_task("a", "labor", {
          let ran = Arc::clone(&ran);
          move || {
            let ran = Arc::clone(&ran);
            let executions = Arc::clone(&executions);
            async move {
              ran.store(true, Ordering::SeqCst);
              executions.fetch_add(1, Ordering::SeqCst);
              TaskResult::Ok(())
            }
          }
        })
        .unwrap();
      self.dup_handles.push(handle);
      self.dup_ran_flags.push(ran);
      return;
    }
    if action == "cancelFirstTask" {
      self.dup_handles[0].cancel();
      return;
    }
    if action == "runDuplicateTaskPhase" {
      let future = self.dup_co.run(UnknownReason);
      self.dup_system.run_until_idle();
      assert!(future.is_completed(), "duplicate task phase must complete");
      self.duplicate_phase_ran = true;
      return;
    }
    if action == "terminateSystem" {
      drop(self.ext_system.terminate());
      self.ext_system.run_until_idle();
      return;
    }
    if action == "accessExtension" {
      self.extension_accessed = true;
      self.extension_access_failed = self.ext_system.register_extension(&CoordinatedShutdownId).is_err();
      return;
    }
    if let Some(args) = action.strip_prefix("registerWatch1(").and_then(|s| s.strip_suffix(')')) {
      let (phase, send_stop) = parse_watch_args(args);
      let phase_name = match phase {
        | ModelWatchPhase::Early => "service-stop",
        | ModelWatchPhase::Late => "before-actor-system-terminate",
      };
      let stop_msg = send_stop.then(|| Message::new("stop1"));
      self.watch_co.add_actor_termination_task(phase_name, "w1", &self.watched_actor, stop_msg).unwrap();
      self.w1 = ModelWatchTask { registered: true, phase, has_stop_msg: send_stop, started: false, done: false };
      return;
    }
    if let Some(args) = action.strip_prefix("registerWatch2(").and_then(|s| s.strip_suffix(')')) {
      let (phase, send_stop) = parse_watch_args(args);
      let phase_name = match phase {
        | ModelWatchPhase::Early => "service-stop",
        | ModelWatchPhase::Late => "before-actor-system-terminate",
      };
      let stop_msg = send_stop.then(|| Message::new("stop2"));
      self.watch_co.add_actor_termination_task(phase_name, "w2", &self.watched_actor, stop_msg).unwrap();
      self.w2 = ModelWatchTask { registered: true, phase, has_stop_msg: send_stop, started: false, done: false };
      return;
    }
    if action == "runEarlyPhase" {
      self.early_phase_ran = true;
      if self.w1.registered && self.w1.phase == ModelWatchPhase::Early {
        self.w1.started = true;
      }
      if self.w2.registered && self.w2.phase == ModelWatchPhase::Early {
        self.w2.started = true;
      }
      self.watch_run_future = Some(self.watch_co.run(UnknownReason));
      self.watch_system.run_until_idle();
      return;
    }
    if action == "runLatePhase" {
      release_gate(&self.early_gate);
      self.watch_system.run_until_idle();
      return;
    }
    if action == "stopWatchedActor" {
      self.watch_system.stop(&self.watched_actor);
      self.watch_system.run_until_idle();
      assert!(self.watch_system.is_actor_terminated(&self.watched_actor));
      return;
    }
    panic!("unrecognized action {action}");
  }

  fn observe(&self) -> ModelWatcherState {
    let early_finished = self.early_done_flag.load(Ordering::SeqCst);
    let late_started = self.late_started_flag.load(Ordering::SeqCst);
    let late_finished =
      self.watch_run_future.as_ref().and_then(CoordinatedShutdownFuture::result).is_some_and(|result| result.is_ok());
    let mut w1 = self.w1;
    let mut w2 = self.w2;
    if w1.registered && w1.phase == ModelWatchPhase::Late && late_started {
      w1.started = true;
    }
    if w2.registered && w2.phase == ModelWatchPhase::Late && late_started {
      w2.started = true;
    }
    if w1.started {
      w1.done = match w1.phase {
        | ModelWatchPhase::Early => early_finished,
        | ModelWatchPhase::Late => late_finished,
      };
    }
    if w2.started {
      w2.done = match w2.phase {
        | ModelWatchPhase::Early => early_finished,
        | ModelWatchPhase::Late => late_finished,
      };
    }
    ModelWatcherState {
      t1: self.slot_state(0),
      t2: self.slot_state(1),
      t3: self.slot_state(2),
      duplicate_phase_ran: self.duplicate_phase_ran,
      duplicate_executions: i64::try_from(self.dup_executions.load(Ordering::SeqCst)).unwrap(),
      system_terminated: self.ext_system.is_terminated(),
      extension_accessed: self.extension_accessed,
      extension_access_failed: self.extension_access_failed,
      actor_alive: self.watched_actor_alive.load(Ordering::SeqCst),
      w1,
      w2,
      early_phase_ran: self.early_phase_ran,
      late_phase_ran: late_started,
      stop_messages_sent: i64::try_from(self.stop_messages_sent.load(Ordering::SeqCst)).unwrap(),
    }
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut harness = WatcherHarness::new();
  for step in steps {
    harness.apply(&step.action);
    let actual = harness.observe();
    if actual != step.ws {
      return Err(Difference { action: step.action.clone(), model: step.ws, actual });
    }
  }
  Ok(())
}

#[test]
fn coordinated_shutdown_watcher_replays_positive_runs() {
  let traces: PositiveTraces = itf::from_str(include_str!("coordinated_shutdown_watcher_traces.json")).unwrap();
  for trace in [
    traces.re_register_same_task_and_cancel_one_test,
    traces.access_extension_after_termination_test,
    traces.actor_termination_without_stop_msg_test,
    traces.actor_termination_already_stopped_test,
    traces.watch_same_actor_twice_in_same_phase_test,
    traces.watch_same_actor_twice_in_different_phases_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn coordinated_shutdown_watcher_rejects_negative_controls() {
  let traces: NegativeTraces =
    itf::from_str(include_str!("coordinated_shutdown_watcher_negative_traces.json")).unwrap();

  let diff = replay(&traces.deduplicate_by_name_breaks_invariant_test).expect_err("deduplicate by name must diverge");
  assert_eq!(diff.action, "runDuplicateTaskPhase");
  assert_eq!(diff.model.duplicate_executions, 1);
  assert_eq!(diff.actual.duplicate_executions, 2);

  let diff = replay(&traces.fail_extension_after_termination_breaks_invariant_test)
    .expect_err("extension access failure must diverge");
  assert_eq!(diff.action, "accessExtension");
  assert!(diff.model.extension_access_failed && !diff.actual.extension_access_failed);

  let diff = replay(&traces.always_send_stop_msg_breaks_invariant_test).expect_err("unexpected stop msg must diverge");
  assert_eq!(diff.action, "runLatePhase");
  assert_eq!(diff.model.stop_messages_sent, 1);
  assert_eq!(diff.actual.stop_messages_sent, 0);

  let diff =
    replay(&traces.premature_watch_complete_breaks_invariant_test).expect_err("premature watch complete must diverge");
  assert_eq!(diff.action, "runLatePhase");
  assert!(diff.model.w1.done && !diff.actual.w1.done);

  let diff = replay(&traces.ignore_second_watch_breaks_invariant_test).expect_err("ignored second watch must diverge");
  assert_eq!(diff.action, "stopWatchedActor");
  assert!(!diff.model.w2.done && diff.actual.w2.done);

  let diff =
    replay(&traces.skip_early_phase_wait_breaks_invariant_test).expect_err("skipped early phase wait must diverge");
  assert_eq!(diff.action, "runLatePhase");
  assert!(diff.model.late_phase_ran && !diff.actual.late_phase_ran);

  let diff = replay(&traces.wait_after_known_termination_breaks_invariant_test)
    .expect_err("a later wait for a known stopped actor must diverge");
  assert_eq!(diff.action, "runLatePhase");
  assert!(diff.model.w2.started && !diff.model.w2.done);
  assert!(diff.actual.w2.started && diff.actual.w2.done);

  let diff = replay(&traces.wait_for_already_stopped_actor_breaks_invariant_test)
    .expect_err("waiting for an already stopped actor must diverge");
  assert_eq!(diff.action, "runLatePhase");
  assert!(diff.model.w1.started && !diff.model.w1.done);
  assert!(diff.actual.w1.started && diff.actual.w1.done);
}
