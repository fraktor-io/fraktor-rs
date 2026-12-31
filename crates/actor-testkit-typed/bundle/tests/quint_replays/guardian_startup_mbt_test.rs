// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `guardian_startup.qnt` on the start of a typed system.
//!
//! The constructor has a thread of its own. An extension holds it while the system
//! is loading, until the replay says how that ends. The replay also runs what the
//! dispatchers are given. The guardian has a dispatcher for itself, and each of its
//! runs is a step. After every step the replay runs whatever the others have.

use std::{
  collections::BTreeSet,
  convert::Infallible,
  io, result,
  sync::{
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::{configuration::LoggingSettings, termination::TerminationFuture, WeakActorSystem},
    dead_letter::DeadLetter,
    extension::ExtensionError,
    logging::LogLevel,
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  eventstream::DeadLetter as TypedDeadLetter,
  extension::{Extension, ExtensionId, TypedExtensionsSetup},
  props::Props,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestKitSettings;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::{
  runs::Runs,
  walks::{Recorder, Walks, SAMPLES, SEED},
  worker_pool::WorkerPool,
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/guardian_startup_contract.qnt";
const STEPS: usize = 12;
const GUARDIAN: &str = "guardian-dispatcher";

/// Fields of the spec's state that a user, an extension or a dispatcher sees.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  ready: bool,
  started: bool,
  seen: Vec<i64>,
  dead: Vec<i64>,
  ended: bool,
}

/// What an extension can keep of the system that loads it.
struct Handles {
  classic: WeakActorSystem,
  guardian: ActorRef<i64>,
  end: TerminationFuture,
}

struct Loaded;

impl Extension for Loaded {}

/// An extension whose loading ends as the replay says.
struct Held {
  loads: Sender<Handles>,
  verdicts: Mutex<Receiver<bool>>,
}

impl ExtensionId for Held {
  type Ext = Loaded;

  fn create_extension(&self, system: &ActorSystem<Infallible>) -> result::Result<Loaded, ExtensionError> {
    let guardian = system.guardian().unsafe_upcast();
    let handles = Handles { classic: system.classic().downgrade(), guardian, end: system.when_terminated() };
    drop(self.loads.send(handles));
    let is_loaded = self.verdicts.lock().unwrap().recv().unwrap_or(false);
    is_loaded.then_some(Loaded).ok_or_else(|| ExtensionError::new("RuntimeException", "the extension fails"))
  }
}

/// A system whose start and whose guardian the replay takes step by step. A constructor
/// that is still loading when this goes gets no verdict, and fails.
struct Startup {
  guardian: Runs,
  others: Runs,
  /// The system holds the other end, in its extension.
  loads: Receiver<Handles>,
  verdicts: Sender<bool>,
  constructor: Option<JoinHandle<ActorSystem<i64>>>,
  handles: Handles,
  system: Option<ActorSystem<i64>>,
  sent: i64,
  /// Whether the guardian has been asked to stop, so that its next run ends it.
  asked: bool,
  record: Arc<Mutex<Observed>>,
}

impl Startup {
  fn new() -> Self {
    let (loading, loads) = mpsc::channel();
    let (verdicts, held) = mpsc::channel();
    let (guardian, others, record) = (Runs::default(), Runs::default(), Arc::default());
    let behavior = Self::behavior(&record);
    let extension = Held { loads: loading, verdicts: Mutex::new(held) };
    let mut dispatchers = Dispatchers::with_defaults();
    for (id, runs) in [(GUARDIAN, &guardian), (DEFAULT_DISPATCHER_ID, &others), (INTERNAL_DISPATCHER_ID, &others)] {
      dispatchers = dispatchers.with_executor(id, Arc::new(runs.clone()), Throughput::new(1));
    }
    let extensions = TypedExtensionsSetup::new().with_library_extension(extension);
    let logging = LoggingSettings::defaults().with_log_level(LogLevel::Error);
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(logging);
    let setup = setup.with_setup(dispatchers).with_setup(extensions);
    let constructor = thread::spawn(move || {
      let props = Props::empty().with_dispatcher_from_config(GUARDIAN);
      ActorSystem::with_setup_and_props(behavior, "GuardianStartup", Arc::new(ChannelBoundary::new()), setup, props)
    });
    let deadline = Instant::now() + Self::dilated(10_000);
    let handles = loop {
      // The constructor waits for the logger, which runs on the default dispatcher.
      while others.run_next() {}
      if let Ok(handles) = loads.recv_timeout(Self::dilated(1)) {
        break handles;
      }
      assert!(Instant::now() < deadline, "the constructor does not come to the extension");
    };
    Self::listen(&handles.classic, &record);
    let constructor = Some(constructor);
    Self { guardian, others, loads, verdicts, constructor, handles, system: None, sent: 0, asked: false, record }
  }

  /// The behavior that a user gives the system.
  fn behavior(record: &Arc<Mutex<Observed>>) -> Behavior<i64> {
    let record = Arc::clone(record);
    Behaviors::setup(move |_ctx| {
      record.lock().unwrap().started = true;
      let record = Arc::clone(&record);
      Behaviors::receive_message(move |number: i64| {
        record.lock().unwrap().seen.push(number);
        Behaviors::same()
      })
    })
  }

  fn listen(classic: &WeakActorSystem, record: &Arc<Mutex<Observed>>) {
    let record = Arc::clone(record);
    let listener = classic.function_ref("dead-letters", move |_: Option<&ClassicActorRef>, event| {
      let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter").clone();
      record.lock().unwrap().dead.extend(TypedDeadLetter::from_classic(letter).with_message(|number: &i64| *number));
    });
    let bus = classic.event_stream().expect("the system runs");
    assert!(bus.subscribe(Some(listener), EventClass::of::<DeadLetter>()), "the system publishes its dead letters");
  }

  fn dilated(millis: u64) -> Duration {
    TestKitSettings::new().dilated(Duration::from_millis(millis))
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "tells" => {
        self.sent += 1;
        match &self.system {
          | Some(system) => system.tell(self.sent),
          | None => self.handles.guardian.tell(self.sent),
        }
      },
      | "starts" => {
        self.verdicts.send(true).map_err(io::Error::other)?;
        let constructor = self.constructor.take().ok_or_else(|| io::Error::other("the system starts once"))?;
        self.system = Some(constructor.join().map_err(|_| io::Error::other("the constructor throws"))?);
      },
      | "fails" => {
        if !self.fail() {
          return Err(io::Error::other("the system does not end").into());
        }
        // The system has gone, and all of its work with it.
        return Ok(());
      },
      | "asks" => {
        drop(self.handles.classic.terminate());
        self.asked = true;
      },
      | "runs" => {
        if !self.guardian.run_next() {
          return Err(io::Error::other("the guardian has no run").into());
        }
      },
      | "over" => return Ok(()),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.run_the_others();
    Ok(())
  }

  fn run_the_others(&self) {
    self.handles.classic.run_until_idle();
    while self.others.run_next() {
      self.handles.classic.run_until_idle();
    }
  }

  /// Lets the start fail, and runs whatever is left to do until the constructor has
  /// returned. Returns whether it has.
  ///
  /// A guardian that was asked to stop before gets its runs at once. Otherwise the
  /// failed start asks it, on the default dispatcher, which has nothing else to do by
  /// then. A run of the guardian before that would handle a message that the failed
  /// start owes to the dead letters.
  fn fail(&mut self) -> bool {
    self.run_the_others();
    match self.verdicts.send(false) {
      | Ok(()) | Err(_) => {},
    }
    let deadline = Instant::now() + Self::dilated(10_000);
    loop {
      while self.others.run_next() {
        self.asked = true;
      }
      while self.asked && (self.guardian.run_next() || self.others.run_next()) {}
      match self.loads.recv_timeout(Self::dilated(1)) {
        | Err(RecvTimeoutError::Disconnected) => {
          while self.guardian.run_next() || self.others.run_next() {}
          if let Some(constructor) = self.constructor.take() {
            drop(constructor.join());
          }
          return true;
        },
        | Err(RecvTimeoutError::Timeout) if Instant::now() < deadline => {},
        | _ => return false,
      }
    }
  }

  fn observed(&self) -> Observed {
    let record = self.record.lock().unwrap().clone();
    Observed { ready: !self.guardian.is_empty(), ended: self.handles.end.is_completed(), ..record }
  }
}

impl Drop for Startup {
  fn drop(&mut self) {
    if self.constructor.is_some() {
      let _ended = self.fail();
    }
    if let Some(system) = self.system.take() {
      drop(self.handles.classic.terminate());
      while !self.handles.end.is_completed() {
        self.run_the_others();
        if !self.guardian.run_next() && self.others.is_empty() {
          break;
        }
      }
      self.run_the_others();
      drop(system);
    }
  }
}

struct Replay(Option<Startup>);

impl ReplayDriver for Replay {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = Some(Startup::new());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?.step(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Observed {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let startup = replay.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(startup.observed())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(Replay(None));
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: None,
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_owned(),
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config { test_name: format!("guardian_startup {init}"), gen_config }),
      recorder,
    )
  } else {
    run_test(recorder, Config { test_name: format!("guardian_startup {init}"), gen_config })
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_startup_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the system diverges at {:?}", walks.divergences);
  let actions = ["init", "tells", "starts", "fails", "asks", "runs", "over"];
  assert_eq!(walks.actions, BTreeSet::from(actions.map(str::to_owned)), "the walks take every action");
}

/// Each broken rule must part from the system, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_startup_rejects_each_mutant() {
  /// An action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  let mutants: [(&str, &[Way]); 4] = [
    ("initWaitsForTheSystem", &[("initWaitsForTheSystem", &["ready"])]),
    ("initStartsAtOnce", &[("fails", &["started"]), ("runs", &["seen", "started"]), ("runs", &["started"])]),
    ("initForgetsTheEarly", &[("runs", &["seen"])]),
    ("initPutsTheEarlyBehind", &[("runs", &["ready", "seen"]), ("runs", &["seen"])]),
  ];
  for (init, ways) in mutants {
    let ways = ways.iter().map(|&(action, fields)| (action.to_owned(), fields.iter().map(|&f| f.to_owned()).collect()));
    assert_eq!(replay(init).divergences, ways.collect(), "`{init}`");
  }
}

/// A worker-driven multi-thread system backed by `ThreadPoolExecutorFactory`
/// that never calls `run_next` or `run_until_idle`.
struct ThreadedStartup {
  guardian: WorkerPool,
  others: WorkerPool,
  /// The system holds the other end, in its extension.
  _loads: Receiver<Handles>,
  verdicts: Sender<bool>,
  constructor: Option<JoinHandle<ActorSystem<i64>>>,
  handles: Handles,
  /// Gets a word once `Terminate` is in the mailbox of the guardian.
  terminate_sent: Receiver<()>,
  system: Option<ActorSystem<i64>>,
  sent: i64,
  /// Whether the guardian has been asked to stop, so that its next run ends it.
  asked: bool,
  record: Arc<Mutex<Observed>>,
}

impl ThreadedStartup {
  fn new() -> Self {
    let (loading, loads) = mpsc::channel();
    let (verdicts, held) = mpsc::channel();
    let factory = WorkerPool::thread_pool_factory();
    let guardian = WorkerPool::new_gated(Arc::clone(&factory));
    let others = WorkerPool::new_open(factory);
    let record = Arc::default();
    let behavior = Startup::behavior(&record);
    let extension = Held { loads: loading, verdicts: Mutex::new(held) };
    let mut dispatchers = Dispatchers::with_defaults();
    for (id, pool) in [(GUARDIAN, &guardian), (DEFAULT_DISPATCHER_ID, &others), (INTERNAL_DISPATCHER_ID, &others)] {
      dispatchers = dispatchers.with_executor(id, Arc::new(pool.clone()), Throughput::new(1));
    }
    let extensions = TypedExtensionsSetup::new().with_library_extension(extension);
    let logging = LoggingSettings::defaults().with_log_level(LogLevel::Error);
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(logging);
    let setup = setup.with_setup(dispatchers).with_setup(extensions);
    let constructor = thread::spawn(move || {
      let props = Props::empty().with_dispatcher_from_config(GUARDIAN);
      ActorSystem::with_setup_and_props(
        behavior,
        "GuardianStartupThreads",
        Arc::new(ChannelBoundary::new()),
        setup,
        props,
      )
    });
    let limit = Startup::dilated(10_000);
    let handles = loads.recv_timeout(limit).expect("the constructor comes to the extension on worker threads");
    Startup::listen(&handles.classic, &record);
    let terminate_sent = Self::terminate_sent(&handles.classic);
    assert!(others.wait_idle(limit), "default and internal worker threads settle after start");
    let constructor = Some(constructor);
    Self {
      guardian,
      others,
      _loads: loads,
      verdicts,
      constructor,
      handles,
      terminate_sent,
      system: None,
      sent: 0,
      asked: false,
      record,
    }
  }

  /// Returns what gets a word once the end of the system has sent the guardian
  /// `Terminate`.
  ///
  /// The last phase of the coordinated shutdown polls its tasks in the order they
  /// were added. The first one, which the shutdown adds itself, sends `Terminate`
  /// when it is polled and then waits for the end. The one added here is polled next.
  fn terminate_sent(classic: &WeakActorSystem) -> Receiver<()> {
    let (sending, terminate_sent) = mpsc::channel();
    let shutdown = classic.coordinated_shutdown().expect("the system runs");
    let marker = move || async move {
      match sending.send(()) {
        | Ok(()) | Err(_) => {},
      }
      Ok(())
    };
    shutdown.add_task("actor-system-terminate", "terminate-sent", marker).expect("the phase is known");
    terminate_sent
  }

  fn step(&mut self, action: &str) -> Result {
    let limit = Startup::dilated(10_000);
    match action {
      | "tells" => {
        self.sent += 1;
        match &self.system {
          | Some(system) => system.tell(self.sent),
          | None => self.handles.guardian.tell(self.sent),
        }
      },
      | "starts" => {
        self.verdicts.send(true).map_err(io::Error::other)?;
        let constructor = self.constructor.take().ok_or_else(|| io::Error::other("the system starts once"))?;
        self.system = Some(constructor.join().map_err(|_| io::Error::other("the constructor throws"))?);
      },
      | "fails" => {
        if !self.fail() {
          return Err(io::Error::other("the system does not end").into());
        }
        return Ok(());
      },
      | "asks" => {
        drop(self.handles.classic.terminate());
        self.asked = true;
      },
      | "runs" => {
        if !self.guardian.run_one(limit) {
          return Err(io::Error::other("the guardian has no run").into());
        }
        if self.asked {
          drop(self.handles.end.try_await_result(limit));
        }
      },
      | "over" => return Ok(()),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    if !self.others.wait_idle(limit) {
      return Err(io::Error::other("worker threads did not settle").into());
    }
    Ok(())
  }

  /// Lets the start fail on worker threads. Returns whether the system has ended as
  /// the failed start owes it.
  ///
  /// The gate of the guardian opens only when `Terminate` is in its mailbox. A run
  /// before that would handle a message that the failed start owes to the dead
  /// letters. That the other pool is idle does not tell, because it may be idle
  /// before the constructor has asked for the end. The constructor is joined after
  /// the gate has opened, because it waits for the end of the guardian. Both happen
  /// also when `Terminate` does not come, so that no thread stays behind.
  fn fail(&mut self) -> bool {
    let limit = Startup::dilated(10_000);
    match self.verdicts.send(false) {
      | Ok(()) | Err(_) => {},
    }
    let is_terminate_sent = self.terminate_sent.recv_timeout(limit).is_ok();
    self.guardian.open();
    if let Some(constructor) = self.constructor.take() {
      drop(constructor.join());
    }
    drop(self.handles.end.try_await_result(limit));
    is_terminate_sent && self.others.wait_idle(limit) && self.handles.end.is_completed()
  }

  fn observed(&self) -> Observed {
    let record = self.record.lock().unwrap().clone();
    Observed { ready: self.guardian.has_pending(), ended: self.handles.end.is_completed(), ..record }
  }
}

impl Drop for ThreadedStartup {
  fn drop(&mut self) {
    let limit = Startup::dilated(10_000);
    if self.constructor.is_some() {
      let _ended = self.fail();
    }
    if let Some(system) = self.system.take() {
      self.guardian.open();
      drop(self.handles.classic.terminate());
      drop(self.handles.end.try_await_result(limit));
      self.others.wait_idle(limit);
      drop(system);
    }
  }
}

struct ThreadedReplay(Option<ThreadedStartup>);

impl ReplayDriver for ThreadedReplay {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = None;
      self.0 = Some(ThreadedStartup::new());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?.step(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ThreadedReplay {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ThreadedReplay> for Observed {
  fn from_driver(replay: &ThreadedReplay) -> Result<Self> {
    let startup = replay.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(startup.observed())
  }
}

/// Replays the walks starting with `init` on a worker-driven multi-thread pool.
fn replay_on_threads(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(ThreadedReplay(None));
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: None,
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_owned(),
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config { test_name: format!("guardian_startup_threads {init}"), gen_config }),
      recorder,
    )
  } else {
    run_test(recorder, Config { test_name: format!("guardian_startup_threads {init}"), gen_config })
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_startup_matches_quint_spec_on_threads() {
  let walks = replay_on_threads("init");
  assert!(walks.divergences.is_empty(), "the threaded system diverges at {:?}", walks.divergences);
  let actions = ["init", "tells", "starts", "fails", "asks", "runs", "over"];
  assert_eq!(walks.actions, BTreeSet::from(actions.map(str::to_owned)), "the walks take every action");
}

/// Each broken rule must part from the worker-driven multi-thread system at the
/// exact diverging action and state fields.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_startup_rejects_each_mutant_on_threads() {
  type Way = (&'static str, &'static [&'static str]);
  let mutants: [(&str, &[Way]); 4] = [
    ("initWaitsForTheSystem", &[("initWaitsForTheSystem", &["ready"])]),
    ("initStartsAtOnce", &[("fails", &["started"]), ("runs", &["seen", "started"]), ("runs", &["started"])]),
    ("initForgetsTheEarly", &[("runs", &["seen"])]),
    ("initPutsTheEarlyBehind", &[("runs", &["ready", "seen"]), ("runs", &["seen"])]),
  ];
  for (init, ways) in mutants {
    let ways = ways.iter().map(|&(action, fields)| (action.to_owned(), fields.iter().map(|&f| f.to_owned()).collect()));
    assert_eq!(replay_on_threads(init).divergences, ways.collect(), "`{init}` on threads");
  }
}
