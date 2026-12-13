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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/actor_ref_materializer_supervisor.qnt`
//! against a real stream supervisor, a materializer bound to it, and the stage references
//! registered on its cell (#1898).
//!
//! Every run is replayed over three registration paths: `ActorRefSource::try_create_logic`,
//! `ActorRefBackpressureSource::create_logic`, and a caller in another actor system registering on
//! the supervisor through its own `WeakActorSystem::try_add_function_ref`. Each path runs once as
//! is and once with an actor of the supervisor's name created again after its stop, so a
//! registration through the old reference must not reach the new incarnation.
//!
//! - `Stopping` is held by a child of the supervisor that stands in for an interpreter. The stop
//!   runs on a thread of its own, and the child's `postStop` waits there until `endStop`, so the
//!   supervisor has handled its `Terminate` and waits for the child's end in between. On the
//!   manually driven dispatcher one step delivers the supervisor's `Terminate`, the child's stop and
//!   the supervisor's finish together, so stepping alone cannot hold this state.
//! - `tryRegister` is the stage factory of one `materialize_traversal`, and `returnTraversal` is the
//!   end of that call. The steps between them run inside the factory.
//! - A bound materializer refuses a traversal of a stopped supervisor before the factory runs. The
//!   replay then registers through the same path directly, which must be refused as well.
//! - `reclaimed` is the number of registered references that have ended. After the last step the
//!   replay ends both systems and expects exactly one `Terminated` per registered reference at a
//!   watcher in the caller system.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  collections::BTreeMap,
  fmt,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, MutexGuard,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, FunctionRef, Props,
  },
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  materializer::StreamMaterializer,
  operators::OverflowStrategy,
  stage_actor::StreamSupervisor,
  traversal::{MatValue, TraversalBuilder},
};
use serde::Deserialize;
use support::{ActorProbe, TestSystem, TestTime};

#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
struct Tag {
  tag: String,
}

#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  owner: Tag,
  materialization: Tag,
  materializer_open: bool,
  registrations: i64,
  reclaimed: i64,
}

impl fmt::Display for State {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "owner={} materialization={} materializerOpen={} registrations={} reclaimed={}",
      self.owner.tag, self.materialization.tag, self.materializer_open, self.registrations, self.reclaimed
    )
  }
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: State,
}

/// How the replay registers the stage reference on the supervisor's cell.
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

/// Stands in for an interpreter actor below the supervisor. Once `beginStop` holds it, its
/// `postStop` waits until the replay lets it go, so the supervisor stays terminating, waiting for
/// the child's end, until `endStop`.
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
    if !self.held.load(Ordering::SeqCst) {
      return Ok(());
    }
    self.entered.send(()).expect("the replay waits for the interpreter's postStop");
    let resume = self.resume.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    resume.recv_timeout(TestTime::dilated(Duration::from_secs(3))).expect("the replay lets the interpreter finish");
    Ok(())
  }
}

/// A reference the caller system registered, removed twice when dropped, as a stage's `postStop`
/// that runs again would.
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

/// What the traversal returns: the stage that removes its reference when dropped.
type Stage = Box<dyn Send>;

struct World {
  path: Path,
  reuse_name: bool,
  owner: Option<ActorSystem>,
  stopping: Option<JoinHandle<ActorSystem>>,
  caller: ActorSystem,
  watcher: ActorProbe,
  supervisor: StreamSupervisor,
  materializer: Arc<StreamMaterializer>,
  interpreter_held: Arc<AtomicBool>,
  interpreter_entered: Receiver<()>,
  resume_interpreter: Sender<()>,
  stop_requested: bool,
  materialization: &'static str,
  registered: Vec<ActorRef>,
  stage: Option<Stage>,
  next: usize,
}

impl World {
  fn start(path: Path, reuse_name: bool) -> Self {
    let (mut owner, supervisor) = TestSystem::start("MaterializerSupervisorOwner");
    let (mut caller, _) = TestSystem::start("MaterializerSupervisorCaller");
    let (entered, interpreter_entered) = mpsc::channel();
    let (resume_interpreter, resume) = mpsc::channel();
    let resume = Arc::new(Mutex::new(resume));
    let interpreter_held = Arc::new(AtomicBool::new(false));
    let held = interpreter_held.clone();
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
    let watcher = ActorProbe::new(&mut caller);
    Self {
      path,
      reuse_name,
      owner: Some(owner),
      stopping: None,
      caller,
      watcher,
      supervisor,
      materializer,
      interpreter_held,
      interpreter_entered,
      resume_interpreter,
      stop_requested: false,
      materialization: "Pending",
      registered: Vec::new(),
      stage: None,
      next: 0,
    }
  }

  /// Registers one stage reference through this world's path.
  fn register(&mut self, attributes: &Attributes) -> Result<Stage, StreamError> {
    let (stage, reference) = match self.path {
      | Path::Source => {
        let (logic, reference) =
          ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 2, OverflowStrategy::Fail)
            .try_create_logic(0, attributes, &self.supervisor)?;
        (Box::new(logic) as Stage, reference)
      },
      | Path::Backpressure => {
        let (logic, reference) = ActorRefBackpressureSource::<i32>::new(
          None,
          Message::new(42_i32),
          CompletionMatcher::empty(),
          FailureMatcher::empty(),
        )
        .create_logic(0, attributes, &self.supervisor)?;
        (Box::new(logic) as Stage, reference)
      },
      | Path::Caller => {
        let caller = self.caller.downgrade();
        let parent = self.supervisor.actor_ref().clone();
        let reference = caller
          .try_add_function_ref(&parent, "caller", |_, _| {})
          .ok_or_else(|| StreamError::from_message("the supervisor refused the caller's registration"))?;
        let actor = reference.as_actor_ref();
        (Box::new(CallerStage { caller, parent, reference }) as Stage, actor)
      },
    };
    self.watcher.watch(&reference);
    self.registered.push(reference);
    Ok(stage)
  }

  fn observe(&self) -> State {
    let actor = self.supervisor.actor_ref();
    let owner = if actor.is_terminated() {
      "Stopped"
    } else if self.stop_requested {
      "Stopping"
    } else {
      "Open"
    };
    let reclaimed = self.registered.iter().filter(|reference| reference.is_terminated()).count();
    State {
      owner: Tag { tag: owner.to_string() },
      materialization: Tag { tag: self.materialization.to_string() },
      materializer_open: !self.materializer.is_shutdown(),
      registrations: i64::try_from(self.registered.len()).expect("registration count"),
      reclaimed: i64::try_from(reclaimed).expect("reclaimed count"),
    }
  }

  /// Compares the state after the current row's action with the row, then moves to the next row.
  fn check(&mut self, run: &str, rows: &[Row]) -> Result<(), String> {
    let row = &rows[self.next];
    let actual = self.observe();
    if actual != row.state {
      return Err(format!("{run} step {} ({}): got {actual}, expected {}", self.next, row.action, row.state));
    }
    self.next += 1;
    Ok(())
  }

  fn apply(&mut self, action: &str) -> Result<(), String> {
    match action {
      | "init" => Ok(()),
      | "beginStop" => self.begin_stop(),
      | "endStop" => self.end_stop(),
      | "endSystem" => {
        drop(self.owner()?.terminate_and_run());
        Ok(())
      },
      | "shutdownMaterializer" => {
        self.materializer.shutdown();
        Ok(())
      },
      | "releaseStage" => {
        drop(self.stage.take().ok_or("releaseStage without a finished stage")?);
        self.materialization = "Released";
        Ok(())
      },
      | other => Err(format!("unexpected Quint action: {other}")),
    }
  }

  /// The owner system, unless a stop thread holds it.
  fn owner(&mut self) -> Result<&mut ActorSystem, String> {
    self.owner.as_mut().ok_or_else(|| "the stop thread holds the owner system".to_string())
  }

  /// Stops the supervisor on a thread of its own, which holds the owner system until the
  /// interpreter child's `postStop` is let go. The supervisor has then handled its `Terminate`.
  fn begin_stop(&mut self) -> Result<(), String> {
    let mut owner = self.owner.take().ok_or("the supervisor is already stopping")?;
    let actor = self.supervisor.actor_ref().clone();
    self.interpreter_held.store(true, Ordering::SeqCst);
    self.stopping = Some(thread::spawn(move || {
      owner.stop(&actor);
      owner.run_until_idle();
      owner
    }));
    self.stop_requested = true;
    self
      .interpreter_entered
      .recv_timeout(TestTime::dilated(Duration::from_secs(3)))
      .map_err(|error| format!("the interpreter child did not reach postStop: {error}"))
  }

  /// Lets the interpreter child finish and takes the owner system back from the stop thread.
  fn join_stop(&mut self) -> Result<(), String> {
    if let Some(stopping) = self.stopping.take() {
      self.resume_interpreter.send(()).map_err(|_| "the interpreter child is gone".to_string())?;
      self.owner = Some(stopping.join().map_err(|_| "the stop thread panicked".to_string())?);
    }
    Ok(())
  }

  fn end_stop(&mut self) -> Result<(), String> {
    self.join_stop()?;
    if !self.reuse_name {
      return Ok(());
    }
    let old = self.supervisor.actor_ref().clone();
    let name = old.path().name().to_string();
    let again = self
      .owner()?
      .downgrade()
      .system_actor_of(Props::empty(), name.as_str())
      .map_err(|error| format!("create {name} again: {error:?}"))?;
    if again.path() != old.path() || again == old {
      return Err(format!("{name} again is not a new incarnation at the same path"));
    }
    Ok(())
  }

  /// Applies and checks the rows after `tryRegister` up to `returnTraversal`, inside the factory.
  fn run_inside_factory(&mut self, run: &str, rows: &[Row]) -> Result<(), String> {
    while let Some(row) = rows.get(self.next).filter(|row| row.action != "returnTraversal") {
      self.apply(&row.action)?;
      self.check(run, rows)?;
    }
    Ok(())
  }

  /// Ends both systems and expects one `Terminated` for each registered reference.
  fn finish(mut self) {
    drop(self.stage.take());
    self.join_stop().expect("take the owner system back");
    let owner = self.owner().expect("the owner system");
    if !owner.is_terminated() {
      drop(owner.terminate_and_run());
    }
    for reference in self.registered.clone() {
      self.watcher.expect_terminated(&reference);
    }
    self.watcher.expect_no_message(Duration::ZERO);
    drop(self.caller.terminate_and_run());
  }
}

impl Drop for World {
  /// A replay that diverged while the supervisor was stopping still lets the stop thread end.
  fn drop(&mut self) {
    drop(self.join_stop());
  }
}

fn lock(world: &Mutex<World>) -> MutexGuard<'_, World> {
  world.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Replays `tryRegister` and, when the registration succeeded, the rows up to `returnTraversal`.
fn materialize(world: &Arc<Mutex<World>>, run: &str, rows: &Arc<Vec<Row>>) -> Result<(), String> {
  let diverged = Arc::new(Mutex::new(None::<String>));
  let factory_ran = Arc::new(AtomicBool::new(false));
  let (inside, steps, failure, ran, name) =
    (world.clone(), rows.clone(), diverged.clone(), factory_ran.clone(), run.to_string());
  let mut builder = TraversalBuilder::atomic(1, 0, 0, move |attributes| {
    ran.store(true, Ordering::SeqCst);
    let mut world = lock(&inside);
    let registered = world.register(attributes);
    world.materialization = if registered.is_ok() { "Registered" } else { "Rejected" };
    let replayed = world.check(&name, &steps).and_then(|()| world.run_inside_factory(&name, &steps));
    if let Err(mismatch) = replayed {
      *failure.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(mismatch);
      return Err(StreamError::from_message("the replay diverged inside the factory"));
    }
    registered.map(MatValue::new)
  });
  builder.complete().map_err(|error| format!("complete the traversal: {error}"))?;
  let traversal = builder.build_traversal().map_err(|error| format!("build the traversal: {error}"))?;
  let materializer = lock(world).materializer.clone();
  let result = materializer.materialize_traversal(&traversal);
  if let Some(mismatch) = diverged.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take() {
    return Err(mismatch);
  }
  let mut world = lock(world);
  if !factory_ran.load(Ordering::SeqCst) {
    if result.is_ok() {
      return Err(format!("{run}: the traversal finished without running its factory"));
    }
    let direct = world.register(&Attributes::none());
    world.materialization = "Rejected";
    drop(direct);
    return world.check(run, rows);
  }
  match result {
    | Ok(value) => {
      let stage = value.downcast::<Stage>().map_err(|_| format!("{run}: the traversal returned another value"))?;
      world.stage = Some(stage);
      world.materialization = "Finished";
    },
    | Err(_) => world.materialization = "Rejected",
  }
  if rows.get(world.next).is_some_and(|row| row.action == "returnTraversal") {
    world.check(run, rows)?;
  }
  Ok(())
}

/// Replays one run over one variant and returns the first step whose state differs from the model.
fn replay(run: &str, rows: Vec<Row>, path: Path, reuse_name: bool) -> Result<(), String> {
  assert!(rows.len() > 1, "{run}: a run takes at least one action after init");
  let rows = Arc::new(rows);
  let world = Arc::new(Mutex::new(World::start(path, reuse_name)));
  while let Some(action) = next_action(&world, &rows) {
    if action == "tryRegister" {
      materialize(&world, run, &rows)?;
    } else {
      let mut world = lock(&world);
      world.apply(&action)?;
      world.check(run, &rows)?;
    }
  }
  let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("{run}: the traversal still holds the world"));
  world.into_inner().unwrap_or_else(|poisoned| poisoned.into_inner()).finish();
  Ok(())
}

fn next_action(world: &Mutex<World>, rows: &[Row]) -> Option<String> {
  let next = lock(world).next;
  rows.get(next).map(|row| row.action.clone())
}

fn load(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("decode actor_ref_materializer_supervisor traces")
}

/// Replays `run` of `json` over every variant and returns the mismatch each variant reports.
fn replay_variants(json: &str, run: &str) -> Vec<Result<(), String>> {
  VARIANTS
    .iter()
    .map(|&(path, reuse_name)| replay(run, load(json).remove(run).expect("the run"), path, reuse_name))
    .collect()
}

#[test]
fn actor_ref_materializer_supervisor_runs_replay_on_real_supervisor() {
  let json = include_str!("actor_ref_materializer_supervisor_traces.json");
  let traces = load(json);
  assert_eq!(traces.len(), 10);
  for run in traces.keys() {
    for (&(path, reuse_name), result) in VARIANTS.iter().zip(replay_variants(json, run)) {
      if let Err(mismatch) = result {
        panic!("{path:?} (name reused: {reuse_name}): {mismatch}");
      }
    }
  }
}

#[test]
fn actor_ref_materializer_supervisor_rejects_mutants() {
  // Each mutant fixture with the run it diverges on and the first step the real supervisor leaves.
  let mutants: [(&str, &str, &str); 7] = [
    (
      include_str!("actor_ref_materializer_supervisor_refuse_while_stopping_traces.json"),
      "registrationWhileStoppingTest",
      "registrationWhileStoppingTest step 2 (tryRegister): got owner=Stopping materialization=Registered \
       materializerOpen=true registrations=1 reclaimed=0, expected owner=Stopping materialization=Rejected \
       materializerOpen=true registrations=0 reclaimed=0",
    ),
    (
      include_str!("actor_ref_materializer_supervisor_finish_after_owner_stopped_traces.json"),
      "stopDuringMaterializationTest",
      "stopDuringMaterializationTest step 4 (returnTraversal): got owner=Stopped materialization=Rejected \
       materializerOpen=true registrations=1 reclaimed=1, expected owner=Stopped materialization=Finished \
       materializerOpen=true registrations=1 reclaimed=1",
    ),
    (
      include_str!("actor_ref_materializer_supervisor_finish_after_owner_stopped_traces.json"),
      "systemEndDuringMaterializationTest",
      "systemEndDuringMaterializationTest step 3 (returnTraversal): got owner=Stopped materialization=Rejected \
       materializerOpen=true registrations=1 reclaimed=1, expected owner=Stopped materialization=Finished \
       materializerOpen=true registrations=1 reclaimed=1",
    ),
    (
      include_str!("actor_ref_materializer_supervisor_keep_ref_after_stop_traces.json"),
      "registrationBeforeStopTest",
      "registrationBeforeStopTest step 4 (endStop): got owner=Stopped materialization=Finished materializerOpen=true \
       registrations=1 reclaimed=1, expected owner=Stopped materialization=Finished materializerOpen=true \
       registrations=1 reclaimed=0",
    ),
    (
      include_str!("actor_ref_materializer_supervisor_keep_ref_after_system_end_traces.json"),
      "systemEndAfterRegistrationTest",
      "systemEndAfterRegistrationTest step 3 (endSystem): got owner=Stopped materialization=Finished \
       materializerOpen=true registrations=1 reclaimed=1, expected owner=Stopped materialization=Finished \
       materializerOpen=true registrations=1 reclaimed=0",
    ),
    (
      include_str!("actor_ref_materializer_supervisor_keep_ref_in_dropped_stage_traces.json"),
      "shutdownDuringMaterializationTest",
      "shutdownDuringMaterializationTest step 3 (returnTraversal): got owner=Open materialization=Rejected \
       materializerOpen=false registrations=1 reclaimed=1, expected owner=Open materialization=Rejected \
       materializerOpen=false registrations=1 reclaimed=0",
    ),
    (
      include_str!("actor_ref_materializer_supervisor_keep_ref_after_release_traces.json"),
      "releaseBeforeStopTest",
      "releaseBeforeStopTest step 3 (releaseStage): got owner=Open materialization=Released materializerOpen=true \
       registrations=1 reclaimed=1, expected owner=Open materialization=Released materializerOpen=true \
       registrations=1 reclaimed=0",
    ),
  ];
  for (json, run, expected) in mutants {
    for (&(path, reuse_name), result) in VARIANTS.iter().zip(replay_variants(json, run)) {
      assert_eq!(
        result.err().as_deref(),
        Some(expected),
        "{path:?} (name reused: {reuse_name}): the mutant must fail on its own step and field"
      );
    }
  }
}
