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

//! Real-path `quint-connect` MBT replay of
//! `crates/actor-testkit/bundle/specs/interface/test_actor_ref_non_actor_supervisor_contract.qnt`
//! (#2623).

use std::{
  cell::RefCell,
  env, fmt, fs,
  io::{self, ErrorKind},
  num::NonZeroUsize,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::{ActorRef, WeakActorRef},
    actor_system::ActorSystem,
    error::ActorCreationError,
    logging::{Error as LogError, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, FunctionRef, Props, Terminated,
  },
  dispatch::{DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::{
  test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID},
  test_kit_extension::TestTimeFactor,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "specs/interface/test_actor_ref_non_actor_supervisor_contract.qnt";
const SEED: &str = "0x2623";
const SAMPLES: usize = 64;
const STEPS: usize = 10;
const REJECTING_DISPATCHER: &str = "rejecting-non-actor-supervisor";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  system_alive: bool,
  child_state: String,
  supervisor_kind: String,
  supervisor_watches_child: bool,
  grandchild_alive: bool,
  grandchild_parent_live: bool,
  error_logged: bool,
  messages_processed: i64,
  terminated_notifications: i64,
  rejected_cleaned_up: bool,
  leaked_after_shutdown: bool,
}

#[derive(Clone, Default)]
struct RejectingFactory;

struct RejectingExec {
  underlying: Box<dyn DispatcherExecutor>,
}

impl DispatcherExecutor for RejectingExec {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    Err(RejectedExecution::new(task).into())
  }

  fn shutdown(&self) {
    self.underlying.shutdown();
  }
}

impl DispatcherExecutorFactory for RejectingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let pool = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("non-zero"));
    Box::new(RejectingExec { underlying: pool.create(name) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

enum ChildCommand {
  Fail,
  SpawnGrandchild,
  GrandchildPing,
  Work,
}

struct GrandchildProbe {
  parent_seen: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for GrandchildProbe {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let parent = ctx.parent();
    *self.parent_seen.lock().expect("parent_seen lock") = Some(parent.clone());
    parent.tell(ChildCommand::GrandchildPing, ctx.self_ref());
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct LifecycleChild {
  processed: Arc<AtomicUsize>,
  grandchild_slot: Arc<Mutex<Option<ActorRef>>>,
  grandchild_parent_seen: Arc<Mutex<Option<ActorRef>>>,
  grandchild_ping_received: Arc<AtomicBool>,
}

impl Actor for LifecycleChild {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<ChildCommand>() {
      match cmd {
        | ChildCommand::Fail => return Err(ActorError::message("boom")),
        | ChildCommand::SpawnGrandchild => {
          let parent_seen = Arc::clone(&self.grandchild_parent_seen);
          let grandchild = ctx
            .actor_of(Props::new(move || GrandchildProbe { parent_seen: Arc::clone(&parent_seen) }), "grandchild")
            .expect("spawn grandchild under unparented TestActorRef");
          *self.grandchild_slot.lock().expect("grandchild_slot lock") = Some(grandchild);
        },
        | ChildCommand::GrandchildPing => {
          self.grandchild_ping_received.store(true, Ordering::SeqCst);
        },
        | ChildCommand::Work => {
          self.processed.fetch_add(1, Ordering::SeqCst);
        },
      }
    }
    Ok(())
  }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
  fn drop(&mut self) {
    self.0.store(true, Ordering::SeqCst);
  }
}

struct GuardedRejectedActor;

impl Actor for GuardedRejectedActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// `/user` runs on a thread and starts `actor` there. Only then `actor` takes a function reference.
fn wait_for_the_cell(system: &ActorSystem, actor: &ActorRef) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  while !system.downgrade().drive_until_started(actor) {
    assert!(Instant::now() < deadline, "/user has not started {}", actor.path());
    thread::yield_now();
  }
}

struct NonActorSupervisorDriver {
  system: Option<ActorSystem>,
  owner: Option<ActorRef>,
  func_supervisor: Option<FunctionRef>,
  supervisor_kind: &'static str,
  supervisor_watches_child: bool,
  child: Option<TestActorRef>,
  weak_child: Option<WeakActorRef>,
  weak_grandchild: Option<WeakActorRef>,
  grandchild_slot: Arc<Mutex<Option<ActorRef>>>,
  grandchild_parent_seen: Arc<Mutex<Option<ActorRef>>>,
  grandchild_ping_received: Arc<AtomicBool>,
  processed: Arc<AtomicUsize>,
  terminated_notifications: Arc<AtomicUsize>,
  error_logged: Arc<AtomicBool>,
  failed: bool,
  had_child: bool,
  rejected_cleaned_up: bool,
  leaked_after_shutdown: bool,
}

impl Default for NonActorSupervisorDriver {
  fn default() -> Self {
    Self {
      system: None,
      owner: None,
      func_supervisor: None,
      supervisor_kind: "none",
      supervisor_watches_child: false,
      child: None,
      weak_child: None,
      weak_grandchild: None,
      grandchild_slot: Arc::new(Mutex::new(None)),
      grandchild_parent_seen: Arc::new(Mutex::new(None)),
      grandchild_ping_received: Arc::new(AtomicBool::new(false)),
      processed: Arc::new(AtomicUsize::new(0)),
      terminated_notifications: Arc::new(AtomicUsize::new(0)),
      error_logged: Arc::new(AtomicBool::new(false)),
      failed: false,
      had_child: false,
      rejected_cleaned_up: false,
      leaked_after_shutdown: false,
    }
  }
}

impl NonActorSupervisorDriver {
  fn reset(&mut self) {
    if let Some(system) = self.system.take() {
      self.child = None;
      self.func_supervisor = None;
      self.owner = None;
      self.grandchild_slot.lock().expect("slot").take();
      self.grandchild_parent_seen.lock().expect("parent_seen").take();
      system.terminate();
    }
    let dispatchers = Dispatchers::new(vec![DispatcherConfig {
      id: CALLING_THREAD_DISPATCHER_ID.to_string(),
      kind: DispatcherKind::CallingThread,
    }])
    .with_executor(REJECTING_DISPATCHER, Arc::new(RejectingFactory), Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("NonActorSupMbt", Arc::new(ChannelBoundary::new()), setup);
    let error_logged = Arc::new(AtomicBool::new(false));
    let error_flag = Arc::clone(&error_logged);
    let log_watcher = system.function_ref("err-watcher", move |_: Option<&ActorRef>, msg: Message| {
      if let Some(err) = msg.downcast_ref::<LogError>() {
        if err
          .message()
          .is_some_and(|text| text.contains("trying to attach child") && text.contains("this is not going to end well"))
        {
          error_flag.store(true, Ordering::SeqCst);
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(log_watcher), EventClass::of::<LogError>()));
    let owner = system.actor_of(Props::empty());
    system.run_until_idle();
    wait_for_the_cell(&system, &owner);

    self.system = Some(system);
    self.owner = Some(owner);
    self.func_supervisor = None;
    self.supervisor_kind = "none";
    self.supervisor_watches_child = false;
    self.child = None;
    self.weak_child = None;
    self.weak_grandchild = None;
    self.grandchild_slot = Arc::new(Mutex::new(None));
    self.grandchild_parent_seen = Arc::new(Mutex::new(None));
    self.grandchild_ping_received = Arc::new(AtomicBool::new(false));
    self.processed = Arc::new(AtomicUsize::new(0));
    self.terminated_notifications = Arc::new(AtomicUsize::new(0));
    self.error_logged = error_logged;
    self.failed = false;
    self.had_child = false;
    self.rejected_cleaned_up = false;
    self.leaked_after_shutdown = false;
  }

  fn spawn_child_under(&mut self, supervisor: &ActorRef, name: &str) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let processed = Arc::clone(&self.processed);
    let grandchild_slot = Arc::clone(&self.grandchild_slot);
    let grandchild_parent_seen = Arc::clone(&self.grandchild_parent_seen);
    let grandchild_ping_received = Arc::clone(&self.grandchild_ping_received);
    let child = TestActorRef::from_props_with_supervisor_and_name(
      &mut *system,
      Props::new(move || LifecycleChild {
        processed: Arc::clone(&processed),
        grandchild_slot: Arc::clone(&grandchild_slot),
        grandchild_parent_seen: Arc::clone(&grandchild_parent_seen),
        grandchild_ping_received: Arc::clone(&grandchild_ping_received),
      }),
      supervisor,
      name,
    )
    .map_err(|err| io::Error::other(format!("unexpected spawn refusal: {err}")))?;
    system.run_until_idle();
    self.weak_child = Some(child.actor_ref().downgrade());
    self.child = Some(child);
    self.had_child = true;
    Ok(())
  }

  fn attach_under_function_ref(&mut self, panic_first: bool) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let owner = self.owner.as_ref().ok_or_else(|| io::Error::other("owner missing"))?.clone();
    let notices = Arc::clone(&self.terminated_notifications);
    let func_ref = system
      .downgrade()
      .try_add_function_ref(
        &owner,
        if panic_first { "panic-sup" } else { "fn-sup" },
        move |_: Option<&ActorRef>, msg: Message| {
          if msg.downcast_ref::<Terminated>().is_some() {
            let prev = notices.fetch_add(1, Ordering::SeqCst);
            assert!(!(panic_first && prev == 0), "supervisor panics on first Terminated");
          }
        },
      )
      .map_err(io::Error::other)?;
    let sup_ref = func_ref.as_actor_ref();
    self.func_supervisor = Some(func_ref);
    self.supervisor_kind = if panic_first { "panickingFunctionRef" } else { "functionRef" };
    self.spawn_child_under(&sup_ref, "child")
  }

  fn attach_under_dead_letters(&mut self) -> QuintResult {
    let dl = self.system.as_ref().ok_or_else(|| io::Error::other("system not initialized"))?.dead_letters();
    self.supervisor_kind = "deadLetters";
    self.spawn_child_under(&dl, "dl-child")
  }

  fn attach_rejected_start(&mut self) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let sup = system.function_ref("rejected-sup", |_: Option<&ActorRef>, _: Message| {});
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = DropFlag(Arc::clone(&dropped));
    let props = Props::new(move || {
      let _keep = &flag;
      GuardedRejectedActor
    })
    .with_dispatcher(REJECTING_DISPATCHER);
    match TestActorRef::from_props_with_supervisor_and_name(system, props, &sup, "rejected-child") {
      | Ok(_) => return Err(io::Error::other("expected RejectedExecution error").into()),
      | Err(ActorCreationError::RejectedExecution(_)) => {},
      | Err(other) => return Err(io::Error::other(format!("unexpected error: {other:?}")).into()),
    }
    self.rejected_cleaned_up = dropped.load(Ordering::SeqCst);
    Ok(())
  }

  fn watch_by_supervisor(&mut self) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let func_ref = self.func_supervisor.as_ref().ok_or_else(|| io::Error::other("no function ref supervisor"))?;
    let child_ref = self.child.as_ref().ok_or_else(|| io::Error::other("no child"))?.actor_ref();
    system.function_ref_watch(func_ref, &child_ref);
    system.run_until_idle();
    self.supervisor_watches_child = true;
    Ok(())
  }

  fn spawn_grandchild(&mut self) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let child = self.child.as_ref().ok_or_else(|| io::Error::other("no child"))?;
    let sender = system.dead_letters();
    child.tell(ChildCommand::SpawnGrandchild, sender);
    system.run_until_idle();
    let grandchild = self.grandchild_slot.lock().expect("slot").take();
    if let Some(grandchild) = grandchild {
      self.weak_grandchild = Some(grandchild.downgrade());
    }
    Ok(())
  }

  fn deliver_message(&mut self) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let child = self.child.as_ref().ok_or_else(|| io::Error::other("no child"))?;
    let sender = system.dead_letters();
    child.tell(ChildCommand::Work, sender);
    system.run_until_idle();
    Ok(())
  }

  fn trigger_failure(&mut self) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let child = self.child.as_ref().ok_or_else(|| io::Error::other("no child"))?;
    let sender = system.dead_letters();
    child.tell(ChildCommand::Fail, sender);
    system.run_until_idle();
    self.failed = true;
    Ok(())
  }

  fn stop_child(&mut self) -> QuintResult {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("system not initialized"))?;
    let child_ref = self.child.as_ref().ok_or_else(|| io::Error::other("no child"))?.actor_ref();
    system.stop(&child_ref);
    system.run_until_idle();
    Ok(())
  }

  fn terminate_system(&mut self) -> QuintResult {
    let mut system = self.system.take().ok_or_else(|| io::Error::other("system already terminated"))?;
    self.child = None;
    self.func_supervisor = None;
    self.owner = None;
    self.grandchild_slot.lock().expect("slot").take();
    self.grandchild_parent_seen.lock().expect("parent_seen").take();
    system.terminate();
    system.run_until_idle();
    drop(system);
    let child_leaked = self.weak_child.as_ref().is_some_and(|w| w.upgrade().is_some());
    let grandchild_leaked = self.weak_grandchild.as_ref().is_some_and(|w| w.upgrade().is_some());
    self.leaked_after_shutdown = child_leaked || grandchild_leaked;
    Ok(())
  }
}

impl Drop for NonActorSupervisorDriver {
  fn drop(&mut self) {
    if let Some(system) = self.system.take() {
      self.child = None;
      self.func_supervisor = None;
      self.owner = None;
      self.grandchild_slot.lock().expect("slot").take();
      self.grandchild_parent_seen.lock().expect("parent_seen").take();
      system.terminate();
    }
  }
}

impl ReplayDriver for NonActorSupervisorDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" => {
        self.reset();
        Ok(())
      },
      | "attachUnderFunctionRef" => self.attach_under_function_ref(false),
      | "attachUnderPanickingFunctionRef" => self.attach_under_function_ref(true),
      | "attachUnderDeadLetters" => self.attach_under_dead_letters(),
      | "attachRejectedStart" => self.attach_rejected_start(),
      | "watchBySupervisor" => self.watch_by_supervisor(),
      | "spawnGrandchild" => self.spawn_grandchild(),
      | "deliverMessage" => self.deliver_message(),
      | "triggerFailure" => self.trigger_failure(),
      | "stopChild" => self.stop_child(),
      | "terminateSystem" => self.terminate_system(),
      | "stayTerminated" => Ok(()),
      | other => Err(io::Error::other(format!("unknown action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for NonActorSupervisorDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<NonActorSupervisorDriver> for Observed {
  fn from_driver(driver: &NonActorSupervisorDriver) -> QuintResult<Self> {
    let system_alive = driver.system.is_some();
    let child_state = if !driver.had_child {
      "none"
    } else if !system_alive || driver.child.as_ref().is_none_or(TestActorRef::is_terminated) {
      "stopped"
    } else if driver.failed {
      "suspended"
    } else {
      "running"
    };
    let grandchild_alive = system_alive
      && driver.weak_grandchild.as_ref().and_then(WeakActorRef::upgrade).is_some_and(|ref_| !ref_.is_terminated());
    let grandchild_parent_live = driver.grandchild_ping_received.load(Ordering::SeqCst)
      && (driver.child.as_ref().is_none()
        || driver.grandchild_parent_seen.lock().expect("parent_seen").as_ref()
          == driver.child.as_ref().map(TestActorRef::actor_ref).as_ref());
    Ok(Self {
      system_alive,
      child_state: child_state.to_owned(),
      supervisor_kind: driver.supervisor_kind.to_owned(),
      supervisor_watches_child: driver.supervisor_watches_child,
      grandchild_alive,
      grandchild_parent_live,
      error_logged: driver.error_logged.load(Ordering::SeqCst),
      messages_processed: i64::try_from(driver.processed.load(Ordering::SeqCst)).expect("count fits i64"),
      terminated_notifications: i64::try_from(driver.terminated_notifications.load(Ordering::SeqCst))
        .expect("count fits i64"),
      rejected_cleaned_up: driver.rejected_cleaned_up,
      leaked_after_shutdown: driver.leaked_after_shutdown,
    })
  }
}

struct TempMutant {
  dir: PathBuf,
  spec: PathBuf,
}

impl TempMutant {
  fn new(name: &str, from: &str, to: &str) -> Self {
    let text = fs::read_to_string(SPEC).expect("read spec");
    assert_eq!(text.matches(from).count(), 1, "mutant `{name}` must match one place in {SPEC}");
    let pid = process::id();
    let mut attempt = 0_u32;
    let dir = loop {
      let candidate = env::temp_dir().join(format!("fraktor-non-actor-sup-mbt-{name}-{pid}-{attempt}"));
      match fs::create_dir(&candidate) {
        | Ok(()) => break candidate,
        | Err(err) if err.kind() == ErrorKind::AlreadyExists => attempt += 1,
        | Err(err) => panic!("create temp dir {}: {err}", candidate.display()),
      }
    };
    let file = Path::new(SPEC).file_name().expect("spec filename");
    let spec = dir.join(file);
    fs::write(&spec, text.replace(from, to)).expect("write mutant spec");
    Self { dir, spec }
  }

  fn spec(&self) -> &str {
    self.spec.to_str().expect("UTF-8 mutant spec path")
  }
}

impl Drop for TempMutant {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.dir));
  }
}

struct Divergence {
  action: String,
  expected_field_diff: bool,
  model: Observed,
  actual: Observed,
}

struct MutantTrail {
  action: String,
  traces_started: usize,
  trace_diverged: bool,
  divergences: Vec<Divergence>,
  differs: fn(&Observed, &Observed) -> bool,
}

struct MutantState {
  value: Observed,
  trail: Option<Rc<RefCell<MutantTrail>>>,
}

impl fmt::Debug for MutantState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.value.fmt(f)
  }
}

impl<'de> Deserialize<'de> for MutantState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    Ok(Self { value: Observed::deserialize(deserializer)?, trail: None })
  }
}

impl PartialEq for MutantState {
  fn eq(&self, other: &Self) -> bool {
    let (model, actual, trail) = match (&self.trail, &other.trail) {
      | (None, Some(trail)) => (&self.value, &other.value, trail),
      | (Some(trail), None) => (&other.value, &self.value, trail),
      | _ => return self.value == other.value,
    };
    let mut trail = trail.borrow_mut();
    if !trail.trace_diverged && model != actual {
      let expected_field_diff = (trail.differs)(model, actual);
      let action = trail.action.clone();
      trail.divergences.push(Divergence { action, expected_field_diff, model: model.clone(), actual: actual.clone() });
      trail.trace_diverged = true;
    }
    true
  }
}

struct MutantDriver {
  inner: NonActorSupervisorDriver,
  trail: Rc<RefCell<MutantTrail>>,
}

impl ReplayDriver for MutantDriver {
  type State = MutantState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let run_step = {
      let mut trail = self.trail.borrow_mut();
      if trail.traces_started == 0 || step.action_taken() == "init" {
        trail.traces_started += 1;
        trail.trace_diverged = false;
      }
      if trail.trace_diverged {
        false
      } else {
        trail.action = step.action_taken().to_owned();
        true
      }
    };
    if run_step {
      ReplayDriver::step(&mut self.inner, step)
    } else {
      Ok(())
    }
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for MutantDriver {
  type State = MutantState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<MutantDriver> for MutantState {
  fn from_driver(driver: &MutantDriver) -> QuintResult<Self> {
    Ok(Self { value: Observed::from_driver(&driver.inner)?, trail: Some(Rc::clone(&driver.trail)) })
  }
}

fn run_replay<D: Driver + ReplayDriver<State = <D as Driver>::State>>(
  test_name: &str,
  spec: &str,
  driver: D,
) -> QuintResult {
  let config = Config {
    test_name: test_name.to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: None,
      init: None,
      step: None,
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_actor_ref_non_actor_supervisor_matches_quint_spec() {
  run_replay("test_actor_ref_non_actor_supervisor", SPEC, NonActorSupervisorDriver::default())
    .expect("real-path non-actor supervisor replay must match the Quint contract");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_actor_ref_non_actor_supervisor_rejects_mutants() {
  struct MutantCase {
    name: &'static str,
    from: &'static str,
    to: &'static str,
    at: &'static str,
    differs: fn(&Observed, &Observed) -> bool,
  }

  let mutants = [
    MutantCase {
      name: "failure_stops_instead_of_suspending",
      from: "childState' = \"suspended\",",
      to: "childState' = \"stopped\",",
      at: "triggerFailure",
      differs: |model, actual| model.child_state != actual.child_state,
    },
    MutantCase {
      name: "panicking_supervisor_notified_twice",
      from: "terminatedNotifications' = if (notifies) terminatedNotifications + 1 else terminatedNotifications,",
      to: "terminatedNotifications' = if (supervisorKind == \"panickingFunctionRef\") terminatedNotifications + 2 else if (notifies) terminatedNotifications + 1 else terminatedNotifications,",
      at: "stopChild",
      differs: |model, actual| model.terminated_notifications != actual.terminated_notifications,
    },
    MutantCase {
      name: "grandchild_gets_dead_letters_parent",
      from: "grandchildParentLive' = true,",
      to: "grandchildParentLive' = false,",
      at: "spawnGrandchild",
      differs: |model, actual| model.grandchild_parent_live != actual.grandchild_parent_live,
    },
    MutantCase {
      name: "rejected_start_leaves_leaked_cell",
      from: "rejectedCleanedUp' = true,",
      to: "rejectedCleanedUp' = false,",
      at: "attachRejectedStart",
      differs: |model, actual| model.rejected_cleaned_up != actual.rejected_cleaned_up,
    },
    MutantCase {
      name: "unstopped_shutdown_leaks",
      from: "rejectedCleanedUp' = rejectedCleanedUp,\n    leakedAfterShutdown' = false,",
      to: "rejectedCleanedUp' = rejectedCleanedUp,\n    leakedAfterShutdown' = true,",
      at: "terminateSystem",
      differs: |model, actual| model.leaked_after_shutdown != actual.leaked_after_shutdown,
    },
  ];

  for mutant in mutants {
    let spec_copy = TempMutant::new(mutant.name, mutant.from, mutant.to);
    let trail = Rc::new(RefCell::new(MutantTrail {
      action: String::new(),
      traces_started: 0,
      trace_diverged: false,
      divergences: Vec::new(),
      differs: mutant.differs,
    }));
    let driver = MutantDriver { inner: NonActorSupervisorDriver::default(), trail: Rc::clone(&trail) };
    run_replay(mutant.name, spec_copy.spec(), driver)
      .unwrap_or_else(|err| panic!("{}: replay failed unexpectedly: {err:#}", mutant.name));
    let trail = trail.borrow();
    assert!(
      trail.traces_started >= SAMPLES,
      "{}: expected {SAMPLES} traces, got {}",
      mutant.name,
      trail.traces_started
    );
    assert!(!trail.divergences.is_empty(), "{}: expected divergence after {}, got none", mutant.name, mutant.at);
    for div in &trail.divergences {
      assert_eq!(
        div.action, mutant.at,
        "{}: diverged at `{}` instead of `{}` (model={:?}, actual={:?})",
        mutant.name, div.action, mutant.at, div.model, div.actual
      );
      assert!(
        div.expected_field_diff,
        "{}: diverged at `{}` on unexpected field (model={:?}, actual={:?})",
        mutant.name, div.action, div.model, div.actual
      );
    }
  }
}
