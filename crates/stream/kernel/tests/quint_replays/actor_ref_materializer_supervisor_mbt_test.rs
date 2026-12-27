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
//! `specs/interface/actor_ref_materializer_supervisor_contract.qnt` against a real stream
//! supervisor, a materializer bound to it, and the stage references registered on its cell (#1898,
//! #2787).

use std::{
  env,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, FunctionRef, Props, Terminated,
  },
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  materializer::StreamMaterializer,
  operators::OverflowStrategy,
  shape::InletId,
  stage::{callback::AsyncCallback, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{MatValue, TraversalBuilder},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|s| s.parse::<f64>().ok()).unwrap_or(1.0);
  duration.mul_f64(factor.max(1.0))
}

fn start_system(name: &str) -> (ActorSystem, StreamSupervisor) {
  let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  system.run_until_idle();
  (system, supervisor)
}

const SPEC: &str = "specs/interface/actor_ref_materializer_supervisor_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("registrationWhileStoppingTest", 4),
  ("stopThenRegisterTest", 4),
  ("registrationBeforeStopTest", 5),
  ("stopDuringMaterializationTest", 5),
  ("stoppingOwnerRefusesTheIslandTest", 5),
  ("releaseBeforeStopTest", 6),
  ("systemEndBeforeRegistrationTest", 3),
  ("systemEndAfterRegistrationTest", 4),
  ("systemEndDuringMaterializationTest", 4),
  ("shutdownDuringMaterializationTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "KeepRefAfterStop",
    run: "registrationBeforeStopTest",
    edits: &[(
      "owner == Stopping,\n    lastAction' = EndStop,\n    owner' = Stopped,\n    materialization' = materialization,\n    materializerOpen' = false,\n    registrations' = registrations,\n    reclaimed' = registrations,",
      "owner == Stopping,\n    lastAction' = EndStop,\n    owner' = Stopped,\n    materialization' = materialization,\n    materializerOpen' = false,\n    registrations' = registrations,\n    reclaimed' = reclaimed,",
    )],
    violates: ("stoppedOwnerKeepsNoReference", "endStop"),
    diverges: "registrationBeforeStopTest step 4 EndStop.reclaimed: expected 0, got 1",
  },
  Mutant {
    name: "KeepRefAfterSystemEnd",
    run: "systemEndAfterRegistrationTest",
    edits: &[(
      "owner != Stopped,\n    lastAction' = EndSystem,\n    owner' = Stopped,\n    materialization' = materialization,\n    materializerOpen' = false,\n    registrations' = registrations,\n    reclaimed' = registrations,",
      "owner != Stopped,\n    lastAction' = EndSystem,\n    owner' = Stopped,\n    materialization' = materialization,\n    materializerOpen' = false,\n    registrations' = registrations,\n    reclaimed' = reclaimed,",
    )],
    violates: ("stoppedOwnerKeepsNoReference", "endSystem"),
    diverges: "systemEndAfterRegistrationTest step 3 EndSystem.reclaimed: expected 0, got 1",
  },
  Mutant {
    name: "StoppedOwnerLeavesMaterializerOpen",
    run: "registrationBeforeStopTest",
    edits: &[(
      "owner == Stopping,\n    lastAction' = EndStop,\n    owner' = Stopped,\n    materialization' = materialization,\n    materializerOpen' = false,",
      "owner == Stopping,\n    lastAction' = EndStop,\n    owner' = Stopped,\n    materialization' = materialization,\n    materializerOpen' = materializerOpen,",
    )],
    violates: ("stoppedOwnerClosesMaterializer", "endStop"),
    diverges: "registrationBeforeStopTest step 4 EndStop.materializerOpen: expected true, got false",
  },
  Mutant {
    name: "KeepRefInDroppedStage",
    run: "shutdownDuringMaterializationTest",
    edits: &[(
      "reclaimed' = if (owner != Open or not(materializerOpen)) registrations else reclaimed,",
      "reclaimed' = if (owner != Open) registrations else reclaimed,",
    )],
    violates: ("rejectedTraversalKeepsNoReference", "returnTraversal"),
    diverges: "shutdownDuringMaterializationTest step 3 ReturnTraversal.reclaimed: expected 0, got 1",
  },
  Mutant {
    name: "KeepRefAfterRelease",
    run: "releaseBeforeStopTest",
    edits: &[(
      "materialization' = Released,\n    materializerOpen' = materializerOpen,\n    registrations' = registrations,\n    reclaimed' = registrations,",
      "materialization' = Released,\n    materializerOpen' = materializerOpen,\n    registrations' = registrations,\n    reclaimed' = reclaimed,",
    )],
    violates: ("releasedStageKeepsNoReference", "releaseStage"),
    diverges: "releaseBeforeStopTest step 3 ReleaseStage.reclaimed: expected 0, got 1",
  },
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SupervisorState {
  owner: Tag,
  materialization: Tag,
  materializer_open: bool,
  registrations: i64,
  reclaimed: i64,
}

#[derive(Clone, Copy, Debug)]
enum Path {
  Source,
  Backpressure,
  Caller,
}

const VARIANTS: [(Path, bool); 6] = [
  (Path::Source, false),
  (Path::Source, true),
  (Path::Backpressure, false),
  (Path::Backpressure, true),
  (Path::Caller, false),
  (Path::Caller, true),
];

struct Interpreter {
  held: Arc<AtomicBool>,
  entered: Sender<()>,
  resume: Arc<Mutex<Receiver<()>>>,
}

impl Actor for Interpreter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    wait_while_held(&self.held, &self.entered, &self.resume);
    Ok(())
  }
}

struct CallerStage {
  caller: WeakActorSystem,
  parent: ActorRef,
  reference: FunctionRef,
}

impl Drop for CallerStage {
  fn drop(&mut self) {
    self.caller.remove_function_ref(&self.parent, &self.reference);
    self.caller.remove_function_ref(&self.parent, &self.reference);
  }
}

/// The sink end of the traversal: it cancels on command, and its `postStop` waits while the replay
/// holds it.
struct StreamEnd {
  held: Arc<AtomicBool>,
  entered: Sender<()>,
  resume: Arc<Mutex<Receiver<()>>>,
  cancel: Arc<Mutex<Option<AsyncCallback<()>>>>,
}

impl StreamEnd {
  fn logic(&self, inlets: Vec<usize>, outlets: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_in_handler(0, Box::new(Ignore));
    let (held, entered, resume) = (self.held.clone(), self.entered.clone(), self.resume.clone());
    logic.set_post_stop(move || wait_while_held(&held, &entered, &resume));
    let cancel = logic.async_callback(|cx, ()| {
      cx.cancel(InletId::new(0), None);
      Ok(())
    });
    *self.cancel.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(cancel);
    logic
  }
}

struct Ignore;

impl InHandler for Ignore {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Ignore {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn wait_while_held(held: &AtomicBool, entered: &Sender<()>, resume: &Mutex<Receiver<()>>) {
  if !held.load(Ordering::SeqCst) {
    return;
  }
  entered.send(()).expect("the replay waits for the interpreter's postStop");
  let resume = resume.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  resume.recv_timeout(dilated(Duration::from_secs(3))).expect("the replay lets the interpreter finish");
}

struct PendingTraversal {
  resume: Sender<()>,
  handle: JoinHandle<Result<MatValue, StreamError>>,
}

struct WatchRef(ActorRef);

struct DeathWatcher {
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for DeathWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchRef(target)) = message.downcast_ref::<WatchRef>() {
      let _watched = context.watch(target)?;
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(terminated.target().clone());
    }
    Ok(())
  }
}

struct World {
  path: Path,
  reuse_name: bool,
  owner: Option<ActorSystem>,
  stopping: Option<JoinHandle<ActorSystem>>,
  caller: ActorSystem,
  watcher: ActorRef,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
  supervisor: StreamSupervisor,
  materializer: Arc<StreamMaterializer>,
  interpreter_held: Arc<AtomicBool>,
  interpreter_entered: Receiver<()>,
  resume_interpreter: Sender<()>,
  stop_requested: bool,
  materialization: &'static str,
  registered: Vec<ActorRef>,
  stage_held: Arc<AtomicBool>,
  end: Arc<StreamEnd>,
  pending_traversal: Option<PendingTraversal>,
}

impl World {
  fn start(path: Path, reuse_name: bool) -> Self {
    let (mut owner, supervisor) = start_system("MaterializerSupervisorOwner");
    let (mut caller, _) = start_system("MaterializerSupervisorCaller");
    let terminated = Arc::new(Mutex::new(Vec::new()));
    let watcher_terminated = terminated.clone();
    let watcher = caller.actor_of(Props::new(move || DeathWatcher { terminated: watcher_terminated.clone() }));
    caller.run_until_idle();
    let (entered, interpreter_entered) = mpsc::channel();
    let (resume_interpreter, resume) = mpsc::channel();
    let resume = Arc::new(Mutex::new(resume));
    let interpreter_held = Arc::new(AtomicBool::new(false));
    let held = interpreter_held.clone();
    let end = Arc::new(StreamEnd {
      held: Arc::new(AtomicBool::new(false)),
      entered: entered.clone(),
      resume: resume.clone(),
      cancel: Arc::default(),
    });
    owner
      .downgrade()
      .try_spawn_child(
        supervisor.actor_ref(),
        Props::new(move || Interpreter { held: held.clone(), entered: entered.clone(), resume: resume.clone() }),
        Some("interpreter"),
        SupervisorStrategy::default_strategy(),
      )
      .expect("start the interpreter child");
    owner.run_until_idle();
    let materializer = Arc::new(StreamMaterializer::defaults().with_supervisor(&supervisor));
    Self {
      path,
      reuse_name,
      owner: Some(owner),
      stopping: None,
      caller,
      watcher,
      terminated,
      supervisor,
      materializer,
      interpreter_held,
      interpreter_entered,
      resume_interpreter,
      stop_requested: false,
      materialization: "Pending",
      registered: Vec::new(),
      stage_held: end.held.clone(),
      end,
      pending_traversal: None,
    }
  }

  fn register_on(
    path: Path,
    supervisor: &StreamSupervisor,
    caller: &WeakActorSystem,
    outlet: usize,
    attributes: &Attributes,
  ) -> Result<(StageLogic, ActorRef), StreamError> {
    match path {
      | Path::Source => {
        let (logic, reference) =
          ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 2, OverflowStrategy::Fail)
            .try_create_logic(outlet, attributes, supervisor)?;
        Ok((logic, reference))
      },
      | Path::Backpressure => {
        let (logic, reference) = ActorRefBackpressureSource::<i32>::new(
          None,
          Message::new(42_i32),
          CompletionMatcher::empty(),
          FailureMatcher::empty(),
        )
        .create_logic(outlet, attributes, supervisor)?;
        Ok((logic, reference))
      },
      | Path::Caller => {
        let parent = supervisor.actor_ref().clone();
        let reference = caller
          .try_add_function_ref(&parent, "caller", |_, _| {})
          .ok_or_else(|| StreamError::from_message("the supervisor refused the caller's registration"))?;
        let actor = reference.as_actor_ref();
        let stage = CallerStage { caller: caller.clone(), parent, reference };
        let mut logic = StageLogic::new(Vec::new(), vec![outlet]);
        logic.set_out_handler(0, Box::new(Ignore));
        logic.set_post_stop(move || drop(stage));
        Ok((logic, actor))
      },
    }
  }

  fn try_register(&mut self) {
    let path = self.path;
    let supervisor = self.supervisor.clone();
    let caller = self.caller.downgrade();
    let materializer = self.materializer.clone();
    let (entered_tx, entered_rx) = mpsc::channel::<Option<ActorRef>>();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let resume_rx = Mutex::new(resume_rx);
    let factory_ran = Arc::new(AtomicBool::new(false));
    let ran = factory_ran.clone();
    let end = self.end.clone();

    let handle = thread::spawn(move || {
      // The end comes first: its `postStop` runs before the source's, so a held one keeps the
      // reference.
      let mut builder = TraversalBuilder::new(1);
      builder.push_atomic(1, 1, 0, move |ins, outs, _| Ok((end.logic(ins, outs), MatValue::not_used())));
      builder.push_atomic(2, 0, 1, move |_, outs, cx| {
        ran.store(true, Ordering::SeqCst);
        let registered = Self::register_on(path, &supervisor, &caller, outs[0], cx.inherited());
        match registered {
          | Ok((stage, reference)) => {
            let _sent = entered_tx.send(Some(reference));
            let rx = resume_rx.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let _resumed = rx.recv_timeout(dilated(Duration::from_secs(5)));
            Ok((stage, MatValue::not_used()))
          },
          | Err(err) => {
            let _sent = entered_tx.send(None);
            let rx = resume_rx.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let _resumed = rx.recv_timeout(dilated(Duration::from_secs(5)));
            Err(err)
          },
        }
      });
      builder.wire_out(0, 0)?;
      builder.add_keep_left();
      builder.complete()?;
      let traversal = builder.build_traversal()?;
      materializer.materialize_traversal(&traversal)
    });

    match entered_rx.recv_timeout(dilated(Duration::from_secs(3))) {
      | Ok(Some(reference)) => {
        self.watcher.tell(WatchRef(reference.clone()), self.watcher.no_sender());
        self.caller.run_until_idle();
        self.registered.push(reference);
        self.materialization = "Registered";
        self.pending_traversal = Some(PendingTraversal { resume: resume_tx, handle });
      },
      | Ok(None) => {
        self.materialization = "Rejected";
        let _sent = resume_tx.send(());
        let _res = handle.join();
      },
      | Err(_) => {
        assert!(!factory_ran.load(Ordering::SeqCst), "factory ran without notifying harness");
        let res = handle.join().expect("traversal thread");
        let Err(error) = res else { panic!("traversal finished without running its factory") };
        let direct = Self::register_on(self.path, &self.supervisor, &self.caller.downgrade(), 0, &Attributes::none());
        assert!(direct.is_err(), "the traversal failed before its factory with a running supervisor: {error}");
        self.materialization = "Rejected";
      },
    }
  }

  fn return_traversal(&mut self) {
    let pending = self.pending_traversal.take().expect("returnTraversal requires pending traversal");
    let _sent = pending.resume.send(());
    let result = pending.handle.join().expect("traversal thread");
    match result {
      | Ok(_) => self.materialization = "Finished",
      | Err(_) => self.materialization = "Rejected",
    }
  }

  fn begin_stop(&mut self) {
    let mut owner = self.owner.take().expect("supervisor is already stopping");
    let actor = self.supervisor.actor_ref().clone();
    let held = if self.materialization == "Finished" { &self.stage_held } else { &self.interpreter_held };
    held.store(true, Ordering::SeqCst);
    self.stopping = Some(thread::spawn(move || {
      owner.stop(&actor);
      owner.run_until_idle();
      owner
    }));
    self.stop_requested = true;
    self
      .interpreter_entered
      .recv_timeout(dilated(Duration::from_secs(3)))
      .expect("the interpreter child did not reach postStop");
  }

  fn join_stop(&mut self) {
    if let Some(stopping) = self.stopping.take() {
      let _sent = self.resume_interpreter.send(());
      self.owner = Some(stopping.join().expect("the stop thread panicked"));
    }
  }

  fn end_stop(&mut self) {
    self.join_stop();
    if !self.reuse_name {
      return;
    }
    let old = self.supervisor.actor_ref().clone();
    let name = old.path().name().to_string();
    let again = self
      .owner
      .as_mut()
      .expect("owner system")
      .downgrade()
      .system_actor_of(Props::empty(), name.as_str())
      .expect("create supervisor name again");
    assert!(again.path() == old.path() && again != old, "{name} again is not a new incarnation at the same path");
  }

  fn end_system(&mut self) {
    let owner = self.owner.as_mut().expect("owner system");
    drop(owner.terminate_and_run());
  }

  fn release_stage(&mut self) {
    let cancel = self.end.cancel.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
    cancel.expect("releaseStage without a finished stage").invoke(());
    self.owner.as_mut().expect("owner system").run_until_idle();
    self.materialization = "Released";
  }

  fn observe(&self) -> SupervisorState {
    let actor = self.supervisor.actor_ref();
    let owner = if actor.is_terminated() {
      "Stopped"
    } else if self.stop_requested {
      "Stopping"
    } else {
      "Open"
    };
    let reclaimed = self.registered.iter().filter(|reference| reference.is_terminated()).count();
    SupervisorState {
      owner: Tag { tag: owner.to_string() },
      materialization: Tag { tag: self.materialization.to_string() },
      materializer_open: !self.materializer.is_shutdown(),
      registrations: i64::try_from(self.registered.len()).expect("registration count"),
      reclaimed: i64::try_from(reclaimed).expect("reclaimed count"),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    if let Some(pending) = self.pending_traversal.take() {
      let _sent = pending.resume.send(());
      let _res = pending.handle.join();
    }
    self.join_stop();
    if let Some(owner) = self.owner.as_mut() {
      if !owner.is_terminated() {
        drop(owner.terminate_and_run());
      }
    }
    self.caller.run_until_idle();
    if !thread::panicking() {
      let received = self.terminated.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
      for reference in &self.registered {
        let count = received.iter().filter(|seen| *seen == reference).count();
        assert_eq!(
          count, 1,
          "expected exactly one Terminated notification for registered reference {reference:?}, got {count}"
        );
      }
      assert_eq!(
        received.len(),
        self.registered.len(),
        "unexpected Terminated notifications: expected {}, got {}",
        self.registered.len(),
        received.len()
      );
    }
    drop(self.caller.terminate_and_run());
  }
}

struct SupervisorDriver {
  path: Path,
  reuse_name: bool,
  world: Option<World>,
}

impl SupervisorDriver {
  fn new(path: Path, reuse_name: bool) -> Self {
    Self { path, reuse_name, world: None }
  }
}

impl ReplayDriver for SupervisorDriver {
  type State = SupervisorState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(World::start(self.path, self.reuse_name)),
      | "TryRegister" => self.world.as_mut().expect("initialized").try_register(),
      | "BeginStop" => self.world.as_mut().expect("initialized").begin_stop(),
      | "EndStop" => self.world.as_mut().expect("initialized").end_stop(),
      | "EndSystem" => self.world.as_mut().expect("initialized").end_system(),
      | "ShutdownMaterializer" => self.world.as_mut().expect("initialized").materializer.shutdown(),
      | "ReturnTraversal" => self.world.as_mut().expect("initialized").return_traversal(),
      | "ReleaseStage" => self.world.as_mut().expect("initialized").release_stage(),
      | "Idle" => {},
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().expect("initialized").observe())
  }
}

impl State<SupervisorDriver> for SupervisorState {
  fn from_driver(driver: &SupervisorDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for SupervisorDriver {
  type State = SupervisorState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn actor_ref_materializer_supervisor_runs_replay_on_real_supervisor() {
  for &(path, reuse_name) in &VARIANTS {
    replay_mbt(SPEC, RUNS, || SupervisorDriver::new(path, reuse_name));
  }
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn actor_ref_materializer_supervisor_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || SupervisorDriver::new(Path::Source, false));
}
