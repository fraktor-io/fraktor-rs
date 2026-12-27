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

//! Autonomous dispatcher-driven multi-thread `quint-connect` MBT replay of
//! `crates/stream/kernel/specs/interface/stream_supervisor_hierarchy_contract.qnt`
//! against `ActorSystem`, `StreamSupervisor`, and `StreamMaterializer` without
//! hand-driving `run_until_idle()` or `run_one()` (#2840).

extern crate fraktor_actor;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

use std::{
  cell::{Cell, RefCell},
  env,
  ffi::OsStr,
  fmt,
  fs::{self, File},
  io::ErrorKind,
  mem,
  path::{Path, PathBuf},
  process::{self, Command},
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  stage::StageLogic,
  stage_actor::{StreamSupervisor, StreamSupervisorCommand, StreamSupervisorReply},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as Replay, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::support::TestTime;

const SPEC: &str = "../kernel/specs/interface/stream_supervisor_hierarchy_contract.qnt";
const SEED: &str = "0x739";

const RUNS: &[(&str, usize)] = &[
  ("spawnAndQueryChildrenTest", 5),
  ("childFailureStopsNotRestartsTest", 4),
  ("stopChildrenAloneTest", 3),
  ("stopChildrenKeepsSupervisorAliveTest", 6),
  ("shutdownPropagatesToChildrenTest", 5),
];

struct Mutant<'a> {
  name: &'a str,
  run: &'a str,
  edits: &'a [(&'a str, &'a str)],
  violates: (&'a str, &'a str),
  diverges: &'a str,
}

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "SiblingSpawnMutant",
    run: "spawnAndQueryChildrenTest",
    edits: &[("liveChildren' = liveChildren + 1,", "liveChildren' = liveChildren,")],
    violates: ("inv_spawn_increases_children", "spawnChild"),
    diverges: "spawnAndQueryChildrenTest step 1 SpawnChild.liveChildren: expected 0, got 1",
  },
  Mutant {
    name: "DefaultStrategyRestartMutant",
    run: "childFailureStopsNotRestartsTest",
    edits: &[(
      "liveChildren' = liveChildren - 1,\n    childFailureCount' = childFailureCount + 1,\n    childRestartCount' = childRestartCount,",
      "liveChildren' = liveChildren,\n    childFailureCount' = childFailureCount + 1,\n    childRestartCount' = childRestartCount + 1,",
    )],
    violates: ("inv_child_failure_stops_not_restarts", "childFails"),
    diverges: "childFailureStopsNotRestartsTest step 2 ChildFails.childRestartCount: expected 1, got 0",
  },
  Mutant {
    name: "StopChildrenKillsSupervisorMutant",
    run: "stopChildrenAloneTest",
    edits: &[(
      "lastAction' = StopChildren,\n    supervisorAlive' = true,",
      "lastAction' = StopChildren,\n    supervisorAlive' = false,",
    )],
    violates: ("inv_stop_children_keeps_supervisor_alive", "stopChildren"),
    diverges: "stopChildrenAloneTest step 2 StopChildren.supervisorAlive: expected false, got true",
  },
];

struct FailNow;
struct WatchSupervisor(ActorRef);

struct ParentHostActor {
  ready_tx: Mutex<Option<Sender<StreamMaterializer>>>,
}

impl Actor for ParentHostActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let materializer =
      StreamMaterializer::from_context_with_attributes(context, Attributes::defaults()).map_err(ActorError::custom)?;
    if let Some(tx) = self.ready_tx.lock().expect("ready_tx").take() {
      let _sent = tx.send(materializer);
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct ProbeActor {
  reply_tx: Sender<StreamSupervisorReply>,
  watched_tx: Sender<()>,
  terminated_tx: Sender<ActorRef>,
}

impl Actor for ProbeActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchSupervisor(target)) = message.downcast_ref::<WatchSupervisor>() {
      let _watched = context.watch(target)?;
      let _sent = self.watched_tx.send(());
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let _sent = self.terminated_tx.send(terminated.target().clone());
      return Ok(());
    }
    if let Some(reply) = message.downcast_ref::<StreamSupervisorReply>() {
      let _sent = self.reply_tx.send(reply.clone());
    }
    Ok(())
  }
}

struct FailingChildActor {
  restarts: Arc<AtomicUsize>,
  abrupt_notified: Arc<AtomicUsize>,
  started_tx: Mutex<Option<Sender<()>>>,
  stopped_tx: Mutex<Option<Sender<()>>>,
}

impl Actor for FailingChildActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(tx) = self.started_tx.lock().expect("started_tx").take() {
      let _sent = tx.send(());
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<FailNow>().is_some() {
      return Err(ActorError::message("simulated stream child failure"));
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.abrupt_notified.fetch_add(1, Ordering::AcqRel);
    if let Some(tx) = self.stopped_tx.lock().expect("stopped_tx").take() {
      let _sent = tx.send(());
    }
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HierarchyState {
  supervisor_alive: bool,
  have_shut_down: bool,
  live_children: i64,
  child_failure_count: i64,
  child_restart_count: i64,
  abrupt_notified: i64,
  last_spawn_accepted: bool,
}

struct MtHierarchyHarness {
  system: ActorSystem,
  supervisor: StreamSupervisor,
  materializer: StreamMaterializer,
  probe: ActorRef,
  reply_rx: Receiver<StreamSupervisorReply>,
  terminated_rx: Receiver<ActorRef>,
  live_children: Vec<(ActorRef, Receiver<()>)>,
  child_failure_count: i64,
  child_restarts: Arc<AtomicUsize>,
  abrupt_notified: Arc<AtomicUsize>,
  last_spawn_accepted: bool,
  next_child_seq: usize,
}

impl MtHierarchyHarness {
  fn wait_timeout() -> Duration {
    TestTime::dilated(Duration::from_secs(5))
  }

  fn poll_interval() -> Duration {
    TestTime::dilated(Duration::from_millis(5))
  }

  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let default_exec = boundary.default_dispatcher_executor_factory().expect("default executor");
    let internal_exec = boundary.internal_dispatcher_executor_factory().expect("internal executor");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, default_exec, Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal_exec, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("StreamSupervisorHierarchyMtMbt", boundary, setup);

    let (ready_tx, ready_rx) = mpsc::channel();
    let ready_slot = Arc::new(Mutex::new(Some(ready_tx)));
    let parent = system.actor_of(Props::new(move || ParentHostActor {
      ready_tx: Mutex::new(ready_slot.lock().expect("ready_slot").take()),
    }));

    let (reply_tx, reply_rx) = mpsc::channel();
    let (watched_tx, watched_rx) = mpsc::channel();
    let (terminated_tx, terminated_rx) = mpsc::channel();
    let probe = system.actor_of(Props::new(move || ProbeActor {
      reply_tx: reply_tx.clone(),
      watched_tx: watched_tx.clone(),
      terminated_tx: terminated_tx.clone(),
    }));

    let materializer = ready_rx.recv_timeout(Self::wait_timeout()).expect("parent host creates materializer");
    let supervisor = materializer.supervisor().expect("non-top-level supervisor").clone();
    assert!(
      supervisor.actor_ref().path().to_string().starts_with(&format!("{}/StreamSupervisor-", parent.path())),
      "StreamSupervisor must be a non-top-level child of {}",
      parent.path()
    );

    probe.tell(WatchSupervisor(supervisor.actor_ref().clone()), probe.no_sender());
    watched_rx.recv_timeout(Self::wait_timeout()).expect("probe watches supervisor");

    Self {
      system,
      supervisor,
      materializer,
      probe,
      reply_rx,
      terminated_rx,
      live_children: Vec::new(),
      child_failure_count: 0,
      child_restarts: Arc::new(AtomicUsize::new(0)),
      abrupt_notified: Arc::new(AtomicUsize::new(0)),
      last_spawn_accepted: true,
      next_child_seq: 0,
    }
  }

  fn query_children_refs(&self) -> Vec<ActorRef> {
    self.supervisor.actor_ref().tell(StreamSupervisorCommand::GetChildren, self.probe.clone());
    match self.reply_rx.recv_timeout(Self::wait_timeout()) {
      | Ok(StreamSupervisorReply::Children(children)) => children,
      | Ok(other) => panic!("GetChildren must reply with StreamSupervisorReply::Children(_), got {other:?}"),
      | Err(err) => panic!("timed out waiting for GetChildren reply: {err}"),
    }
  }

  fn query_live_children(&self) -> i64 {
    if self.supervisor.actor_ref().is_terminated() {
      return 0;
    }
    self.query_children_refs().len() as i64
  }

  fn wait_until(description: &str, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Self::wait_timeout();
    while Instant::now() < deadline {
      if predicate() {
        return;
      }
      thread::sleep(Self::poll_interval());
    }
    assert!(predicate(), "timed out waiting for {description}");
  }

  fn spawn_child(&mut self) {
    let restarts = self.child_restarts.clone();
    let abrupt = self.abrupt_notified.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let (stopped_tx, stopped_rx) = mpsc::channel();
    let started_slot = Arc::new(Mutex::new(Some(started_tx)));
    let stopped_slot = Arc::new(Mutex::new(Some(stopped_tx)));
    let name = format!("flow-child-{}", self.next_child_seq);
    self.next_child_seq += 1;
    let props = Props::new(move || FailingChildActor {
      restarts: restarts.clone(),
      abrupt_notified: abrupt.clone(),
      started_tx: Mutex::new(started_slot.lock().expect("started_slot").take()),
      stopped_tx: Mutex::new(stopped_slot.lock().expect("stopped_slot").take()),
    });
    match self.supervisor.actor_of(props, &name) {
      | Ok(child) => {
        started_rx.recv_timeout(Self::wait_timeout()).expect("child actor pre_start");
        self.live_children.push((child, stopped_rx));
        self.last_spawn_accepted = true;
      },
      | Err(_) => {
        self.last_spawn_accepted = false;
      },
    }
  }

  fn query_children(&self) {
    let _count = self.query_live_children();
  }

  fn child_fails(&mut self) {
    assert!(!self.live_children.is_empty(), "at least one live child to fail");
    let (target, stopped_rx) = self.live_children.remove(0);
    target.tell(FailNow, target.no_sender());
    stopped_rx.recv_timeout(Self::wait_timeout()).expect("failed child post_stop");
    Self::wait_until("failed child removal from supervisor", || {
      target.is_terminated() && !self.query_children_refs().contains(&target)
    });
    self.child_failure_count += 1;
  }

  fn stop_children(&mut self) {
    self.supervisor.actor_ref().tell(StreamSupervisorCommand::StopChildren, self.probe.clone());
    match self.reply_rx.recv_timeout(Self::wait_timeout()) {
      | Ok(StreamSupervisorReply::StoppedChildren) => {},
      | Ok(other) => panic!("StopChildren must reply with StoppedChildren, got {other:?}"),
      | Err(err) => panic!("timed out waiting for StoppedChildren reply: {err}"),
    }
    let stopped = mem::take(&mut self.live_children);
    for (_child, stopped_rx) in stopped {
      stopped_rx.recv_timeout(Self::wait_timeout()).expect("stopped child post_stop");
    }
    Self::wait_until("supervisor children drained after StopChildren", || self.query_children_refs().is_empty());
  }

  fn shutdown_materializer(&mut self) {
    self.materializer.shutdown();
    let stopped = mem::take(&mut self.live_children);
    for (_child, stopped_rx) in stopped {
      stopped_rx.recv_timeout(Self::wait_timeout()).expect("child post_stop during shutdown");
    }
    let terminated = self.terminated_rx.recv_timeout(Self::wait_timeout()).expect("supervisor Terminated notification");
    assert_eq!(terminated, *self.supervisor.actor_ref(), "unexpected Terminated target");
    Self::wait_until("supervisor actor marked terminated", || self.supervisor.actor_ref().is_terminated());
  }

  fn spawn_after_shutdown(&mut self) {
    let mut logic = StageLogic::new(Vec::new(), Vec::new());
    logic.set_pre_start(|_cx| Ok::<(), StreamError>(()));
    let interpreter = GraphInterpreter::new(vec![logic], Vec::new());
    let spawn_result = self.materializer.materialize_interpreter(interpreter, None);
    self.last_spawn_accepted = spawn_result.is_ok();
  }

  fn observe(&self) -> HierarchyState {
    let live_children = self.query_live_children();
    HierarchyState {
      supervisor_alive: !self.supervisor.actor_ref().is_terminated(),
      have_shut_down: self.materializer.is_shutdown(),
      live_children,
      child_failure_count: self.child_failure_count,
      child_restart_count: self.child_restarts.load(Ordering::Acquire) as i64,
      abrupt_notified: self.abrupt_notified.load(Ordering::Acquire) as i64,
      last_spawn_accepted: self.last_spawn_accepted,
    }
  }
}

impl Drop for MtHierarchyHarness {
  fn drop(&mut self) {
    let _terminated = self.system.terminate().try_await_result(Self::wait_timeout());
  }
}

#[derive(Default)]
struct MtHierarchyDriver {
  harness: Option<MtHierarchyHarness>,
  observed: Option<HierarchyState>,
}

impl ReplayDriver for MtHierarchyDriver {
  type State = HierarchyState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {
        let h = MtHierarchyHarness::new();
        self.observed = Some(h.observe());
        self.harness = Some(h);
      },
      | "SpawnChild" => {
        let h = self.harness.as_mut().expect("initialized");
        h.spawn_child();
        self.observed = Some(h.observe());
      },
      | "QueryChildren" => {
        let h = self.harness.as_mut().expect("initialized");
        h.query_children();
        self.observed = Some(h.observe());
      },
      | "ChildFails" => {
        let h = self.harness.as_mut().expect("initialized");
        h.child_fails();
        self.observed = Some(h.observe());
      },
      | "StopChildren" => {
        let h = self.harness.as_mut().expect("initialized");
        h.stop_children();
        self.observed = Some(h.observe());
      },
      | "ShutdownMaterializer" => {
        let h = self.harness.as_mut().expect("initialized");
        h.shutdown_materializer();
        self.observed = Some(h.observe());
      },
      | "SpawnAfterShutdown" => {
        let h = self.harness.as_mut().expect("initialized");
        h.spawn_after_shutdown();
        self.observed = Some(h.observe());
      },
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observed.clone().expect("state observed after every step"))
  }
}

impl State<MtHierarchyDriver> for HierarchyState {
  fn from_driver(driver: &MtHierarchyDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for MtHierarchyDriver {
  type State = HierarchyState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[derive(Default)]
struct Progress {
  steps: Cell<usize>,
  action: RefCell<String>,
  divergence: RefCell<Option<String>>,
}

struct Observed<D> {
  driver: D,
  progress: Rc<Progress>,
}

#[derive(Debug)]
struct ObservedState<S> {
  state: S,
  progress: Option<Rc<Progress>>,
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for ObservedState<S> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
    S::deserialize(deserializer).map(|state| Self { state, progress: None })
  }
}

impl fmt::Debug for Progress {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "step {} {}", self.steps.get(), self.action.borrow())
  }
}

impl<S: Serialize> PartialEq for ObservedState<S> {
  fn eq(&self, implementation: &Self) -> bool {
    let progress = implementation.progress.as_ref().expect("the implementation's state is on the right");
    let model = serde_json::to_value(&self.state).expect("model state");
    let actual = serde_json::to_value(&implementation.state).expect("implementation state");
    let Err(difference) = compare(&model, &actual) else {
      return true;
    };
    let step = progress.steps.get() - 1;
    *progress.divergence.borrow_mut() = Some(format!("step {step} {}.{difference}", progress.action.borrow()));
    false
  }
}

fn compare(model: &Value, implementation: &Value) -> Result<(), String> {
  for (field, want) in model.as_object().expect("a state with named fields") {
    let got = implementation.get(field);
    if got != Some(want) {
      let got = got.map_or_else(|| "no field".into(), Value::to_string);
      return Err(format!("{field}: expected {want}, got {got}"));
    }
  }
  Ok(())
}

impl<D> State<Observed<D>> for ObservedState<D::State>
where
  D: Driver,
  D::State: Serialize + DeserializeOwned,
{
  fn from_driver(observed: &Observed<D>) -> QuintResult<Self> {
    Ok(Self { state: D::State::from_driver(&observed.driver)?, progress: Some(Rc::clone(&observed.progress)) })
  }
}

impl<D> Driver for Observed<D>
where
  D: Driver,
  D::State: Serialize + DeserializeOwned,
{
  type State = ObservedState<D::State>;

  fn step(&mut self, step: &Step) -> QuintResult {
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(step.action_taken().to_owned());
    self.driver.step(step)
  }

  fn config() -> Config {
    D::config()
  }
}

impl<D> ReplayDriver for Observed<D>
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  type State = ObservedState<D::State>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(step.action_taken().to_owned());
    self.driver.step(step)
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(ObservedState { state: self.driver.observe_state()?, progress: Some(Rc::clone(&self.progress)) })
  }

  fn config() -> ReplayConfig {
    D::config()
  }
}

fn cache_prefix_for(spec: &str) -> &str {
  Path::new(spec).file_stem().and_then(OsStr::to_str).expect("UTF-8 spec stem")
}

fn replay_cached_entry<D>(cache_prefix: &str, run: &str, driver: D) -> Result<usize, String>
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  let progress = Rc::new(Progress::default());
  let observed = Observed { driver, progress: Rc::clone(&progress) };
  let entry_id = format!("{cache_prefix}/{run}");
  let result = ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, observed);
  let divergence = progress.divergence.take();
  match (result, divergence) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(divergence)) => Err(format!("{run} {divergence}")),
    | (result, _) => panic!("{run}: the replay stopped without a divergence: {result:?}"),
  }
}

fn replay_live<D>(spec: &str, run: &str, driver: D) -> Result<usize, String>
where
  D: Driver,
  D::State: Serialize + DeserializeOwned,
{
  let progress = Rc::new(Progress::default());
  let config = Replay {
    test_name: run.into(),
    gen_config: TestConfig { spec: spec.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  };
  let result = run_test(Observed { driver, progress: Rc::clone(&progress) }, config);
  let divergence = progress.divergence.take();
  match (result, divergence) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(divergence)) => Err(format!("{run} {divergence}")),
    | (result, _) => panic!("{run}: the replay stopped without a divergence: {result:?}"),
  }
}

fn replay_mbt<D>(spec: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let prefix = cache_prefix_for(spec);
      for (run, states) in runs {
        assert_eq!(replay_cached_entry(prefix, run, driver()), Ok(*states), "{run}");
      }
    },
    | ReplayMode::Live => {
      for (run, states) in runs {
        assert_eq!(replay_live(spec, run, driver()), Ok(*states), "{run}");
      }
    },
  }
}

fn without_expects(source: &str) -> String {
  let mut kept = String::new();
  let mut rest = source;
  while let Some(at) = rest.find(".expect(") {
    kept.push_str(&rest[..at]);
    let mut depth = 0_usize;
    let close = rest[at..].find(|c| {
      depth = depth + usize::from(c == '(') - usize::from(c == ')');
      c == ')' && depth == 0
    });
    rest = &rest[at + close.expect("a closed expectation") + 1..];
  }
  kept + rest
}

fn reserve_temp_dir(prefix: &str) -> PathBuf {
  let mut attempt = 0_u32;
  loop {
    let dir = env::temp_dir().join(format!("{prefix}-{}-{attempt}", process::id()));
    match fs::create_dir(&dir) {
      | Ok(()) => return dir,
      | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create temporary directory {}: {error}", dir.display()),
    }
  }
}

struct SpecCopy {
  dir: PathBuf,
  spec: PathBuf,
}

impl SpecCopy {
  fn new(spec: &str, name: &str, source: &str) -> Self {
    let file = Path::new(spec).file_name().expect("a spec file");
    let stem = Path::new(file).file_stem().expect("a spec name").to_string_lossy();
    let dir = reserve_temp_dir(&format!("fraktor-mbt-{stem}-{name}"));
    let copy = Self { spec: dir.join(file), dir };
    fs::write(&copy.spec, source).expect("write the spec");
    copy
  }

  fn path(&self) -> &str {
    self.spec.to_str().expect("a UTF-8 temporary path")
  }

  fn violation(&self, invariant: &str) -> Option<Vec<Value>> {
    let itf = self.dir.join(format!("{invariant}.itf.json"));
    let printed = self.dir.join(format!("{invariant}.out"));
    let stdout = File::create(&printed).expect("create the file for quint's output");
    let stderr = stdout.try_clone().expect("share the file for quint's output");
    let status = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
      .args(["run", "--mbt", "--max-steps=20", "--max-samples=10000"])
      .arg(format!("--seed={SEED}"))
      .arg(format!("--invariant={invariant}"))
      .arg(format!("--out-itf={}", itf.display()))
      .arg(&self.spec)
      .env_remove("FORCE_COLOR")
      .env("NO_COLOR", "1")
      .stdout(stdout)
      .stderr(stderr)
      .status()
      .expect("run quint");
    let text = fs::read(&printed).expect("read quint's output");
    let text = String::from_utf8_lossy(&text);
    let ended = format!("quint run --invariant={invariant} ended with {status}, stdout and stderr:\n{text}");
    if status.success() && text.contains("[ok]") {
      return None;
    }
    assert!(text.contains("[violation]"), "no result: {ended}");
    let trace = fs::read(&itf).unwrap_or_else(|error| panic!("no trace: {error}: {ended}"));
    let trace: Value = serde_json::from_slice(&trace).unwrap_or_else(|error| panic!("no ITF trace: {error}: {ended}"));
    Some(trace["states"].as_array().expect("states").clone())
  }
}

impl Drop for SpecCopy {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.dir));
  }
}

fn assert_rejects_mutants<D>(spec: &str, mutants: &[Mutant<'_>], driver: impl Fn() -> D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  let source = fs::read_to_string(spec).expect("read the spec");
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let prefix = cache_prefix_for(spec);
    for Mutant { name, run, edits, diverges, .. } in mutants {
      let mut edited = source.clone();
      for (before, after) in *edits {
        assert_eq!(edited.matches(before).count(), 1, "{name}: `{before}` names one place in {spec}");
        edited = edited.replacen(before, after, 1);
      }
      let entry_suffix = format!("mutant/{name}");
      let actual = replay_cached_entry(prefix, &entry_suffix, driver()).map_err(|err| {
        err.strip_prefix(&format!("{entry_suffix} ")).map_or(err.clone(), |rest| format!("{run} {rest}"))
      });
      assert_eq!(actual, Err((*diverges).into()), "{name}");
    }
    return;
  }
  let fixed = SpecCopy::new(spec, "fixed", &source);
  assert_eq!(fixed.violation("invariant"), None, "the invariant holds without a mutation");
  let unexpecting = SpecCopy::new(spec, "fixed", &without_expects(&source));
  for Mutant { name, run, edits, violates: (term, action), diverges } in mutants {
    let unmutated = replay_live(unexpecting.path(), run, driver());
    assert!(unmutated.is_ok(), "{name}: {run} diverges without the mutation: {unmutated:?}");
    let mut edited = source.clone();
    for (before, after) in *edits {
      assert_eq!(edited.matches(before).count(), 1, "{name}: `{before}` names one place in {spec}");
      edited = edited.replacen(before, after, 1);
    }
    let broken = SpecCopy::new(spec, name, &edited);
    let by_invariant = broken.violation("invariant").unwrap_or_else(|| panic!("{name}: the invariant holds"));
    let by_term = broken.violation(term).unwrap_or_else(|| panic!("{name}: {term} holds"));
    assert_eq!(by_term.last().expect("a state")["mbt::actionTaken"], **action, "{name}: {term}");
    assert_eq!(by_term, by_invariant, "{name}: {term} and the invariant fail on the same trace");
    let replayed = SpecCopy::new(spec, name, &without_expects(&edited));
    assert_eq!(replay_live(replayed.path(), run, driver()), Err((*diverges).into()), "{name}");
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn stream_supervisor_hierarchy_mt_replays_all_runs() {
  replay_mbt(SPEC, RUNS, MtHierarchyDriver::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn stream_supervisor_hierarchy_mt_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, MtHierarchyDriver::default);
}
