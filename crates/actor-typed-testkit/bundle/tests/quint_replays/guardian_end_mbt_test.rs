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

//! Replays `guardian_end.qnt` on a typed system and an actor below `/system`.
//!
//! The guardian and the listener have a dispatcher each, and each of their runs is a
//! step. `/system` has the default dispatcher, and `runsSystem` runs all that this one
//! has been given.

use std::{
  any::Any,
  collections::BTreeSet,
  io, result,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::{
      configuration::LoggingSettings,
      coordinated_shutdown::{ActorSystemTerminateReason, CoordinatedShutdownId},
    },
    logging::{EventSink, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props as ClassicProps,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  props::Props,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{TestError, TestKitSettings};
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

const SPEC: &str = "../../actor-typed/kernel/specs/interface/guardian_end_contract.qnt";
const STEPS: usize = 12;
const GUARDIAN: &str = "guardian-dispatcher";
const LISTENER: &str = "listener-dispatcher";

/// Fields of the spec's state that somebody outside the system sees.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  stopped: bool,
  heard: Vec<i64>,
  shut_down: bool,
  failed: bool,
  ended: bool,
}

#[derive(Clone, Default)]
struct Record(Arc<Mutex<Observed>>);

impl Record {
  fn note(&self, change: impl FnOnce(&mut Observed)) {
    change(&mut self.0.lock().unwrap());
  }
}

/// The supervisor of the guardian logs nothing, so an Error comes from `/`.
impl EventSink for Record {
  fn publish(&self, event: &dyn LogEvent) {
    self.note(|seen| seen.failed |= event.level() == LogLevel::Error);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct Listener {
  record: Record,
  has_stopped: Arc<AtomicBool>,
}

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let word = *message.downcast_ref::<i64>().expect("the guardian says a number");
    self.record.note(|seen| seen.heard.push(word));
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.has_stopped.store(true, Ordering::Release);
    Ok(())
  }
}

/// What the guardian is sent: a message of the spec, and the word that goes with it.
struct Told {
  message: String,
  word: i64,
  listener: ClassicActorRef,
}

fn guardian_behavior(record: &Record) -> Behavior<Told> {
  let record = record.clone();
  let behavior = Behaviors::try_receive_with_signal(
    |_, told: Told| {
      if told.message != "stop" {
        told.listener.tell(told.word, told.listener.no_sender());
      }
      match told.message.as_str() {
        | "word" => Ok(Behaviors::same()),
        | "failure" => Err(ActorError::from(TestError::new("the guardian fails"))),
        | _ => Ok(Behaviors::stopped()),
      }
    },
    move |_, signal| {
      if matches!(signal, Signal::PostStop) {
        record.note(|seen| seen.stopped = true);
      }
      Ok(Behaviors::same())
    },
  );
  Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::stop().with_logging_enabled(false))
}

/// A system whose runs the replay takes step by step.
struct Ending {
  guardian: Runs,
  listener: Runs,
  others: Runs,
  system: ActorSystem<Told>,
  hears: ClassicActorRef,
  has_stopped: Arc<AtomicBool>,
  words: i64,
  record: Record,
}

impl Ending {
  fn new() -> Self {
    let (guardian, listener, others) = (Runs::default(), Runs::default(), Runs::default());
    let mut dispatchers = Dispatchers::with_defaults();
    for (id, runs) in [
      (GUARDIAN, &guardian),
      (LISTENER, &listener),
      (DEFAULT_DISPATCHER_ID, &others),
      (INTERNAL_DISPATCHER_ID, &others),
    ] {
      dispatchers = dispatchers.with_executor(id, Arc::new(runs.clone()), Throughput::new(1));
    }
    let logging = LoggingSettings::defaults().with_log_level(LogLevel::Error);
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(logging);
    let setup = setup.with_setup(dispatchers);
    let record = Record::default();
    let behavior = guardian_behavior(&record);
    let constructor = thread::spawn(move || {
      let props = Props::empty().with_dispatcher_from_config(GUARDIAN);
      ActorSystem::with_setup_and_props(behavior, "GuardianEnd", Arc::new(ChannelBoundary::new()), setup, props)
    });
    // The constructor waits for the logger, which runs on the default dispatcher.
    while !constructor.is_finished() {
      others.run_next();
      thread::yield_now();
    }
    let system = constructor.join().expect("the system starts");
    system.classic().set_event_sink(Arc::new(record.clone()));
    let has_stopped = Arc::<AtomicBool>::default();
    let hearing = (record.clone(), Arc::clone(&has_stopped));
    let props = ClassicProps::new(move || Listener { record: hearing.0.clone(), has_stopped: Arc::clone(&hearing.1) });
    let hears = system.classic().downgrade().system_actor_of(props.with_dispatcher(LISTENER), "listener");
    let hears = hears.expect("a free name");
    let ending = Self { guardian, listener, others, system, hears, has_stopped, words: 0, record };
    while ending.guardian.run_next() || ending.listener.run_next() || ending.others.run_next() {}
    ending
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "tells" => {
        let message = step.nondet_pick("message").ok_or_else(|| io::Error::other("the step picks a message"))?;
        let message = String::deserialize(message.clone())?;
        self.words += i64::from(message != "stop");
        self.system.tell(Told { message, word: self.words, listener: self.hears.clone() });
      },
      | "asks" => {
        drop(self.system.terminate());
        self.run_the_others();
      },
      | "runsGuardian" => {
        self.guardian.run_next();
      },
      | "runsSystem" => self.run_the_others(),
      | "runsListener" => {
        self.listener.run_next();
        if self.has_stopped.load(Ordering::Relaxed) {
          self.run_the_others();
        }
      },
      | "over" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn run_the_others(&self) {
    while self.others.run_next() {}
  }

  fn observed(&self) -> Observed {
    let shutdown = self.system.classic().extension(&CoordinatedShutdownId).ok();
    let reason = shutdown.and_then(|shutdown| shutdown.shutdown_reason()).map(|reason| reason as Arc<dyn Any>);
    Observed {
      shut_down: reason.is_some_and(|reason| reason.is::<ActorSystemTerminateReason>()),
      ended: self.system.when_terminated().is_completed(),
      ..self.record.0.lock().unwrap().clone()
    }
  }
}

impl Drop for Ending {
  fn drop(&mut self) {
    drop(self.system.terminate());
    while self.guardian.run_next() || self.listener.run_next() || self.others.run_next() {}
  }
}

struct Replay(Option<Ending>);

impl ReplayDriver for Replay {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken().starts_with("init") {
      self.0 = Some(Ending::new());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?.step(step)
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
    let ending = replay.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(ending.observed())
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
      &(Config { test_name: format!("guardian_end {init}"), gen_config }),
      recorder,
    )
  } else {
    run_test(recorder, Config { test_name: format!("guardian_end {init}"), gen_config })
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_end_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the system diverges at {:?}", walks.divergences);
  let actions = ["init", "tells", "asks", "runsGuardian", "runsSystem", "runsListener", "over"];
  assert_eq!(walks.actions, BTreeSet::from(actions.map(str::to_owned)), "the walks take every action");
}

/// Each broken rule must part from the system, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_end_rejects_each_mutant() {
  /// An action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  let mutants: [(&str, &[Way]); 3] = [
    ("initOnlyStops", &[("runsGuardian", &["shutDown"])]),
    ("initRethrows", &[("runsGuardian", &["failed"])]),
    ("initTakesNoTurn", &[("runsListener", &["ended"]), ("runsListener", &["ended", "heard"])]),
  ];
  for (init, ways) in mutants {
    let ways = ways.iter().map(|&(action, fields)| (action.to_owned(), fields.iter().map(|&f| f.to_owned()).collect()));
    assert_eq!(replay(init).divergences, ways.collect(), "`{init}`");
  }
}

/// A worker-driven multi-thread system backed by `ThreadPoolExecutorFactory`
/// that never calls `run_next` or `run_until_idle`.
struct ThreadedEnding {
  guardian: WorkerPool,
  listener: WorkerPool,
  others: WorkerPool,
  system: ActorSystem<Told>,
  hears: ClassicActorRef,
  has_stopped: Arc<AtomicBool>,
  words: i64,
  /// Whether the spec may run a listener that the system has no run for.
  /// `initTakesNoTurn` does: it stops the listener before `/system` has asked it to,
  /// and the replay parts from the system there. A missing run is an error otherwise.
  listener_may_miss: bool,
  record: Record,
}

impl ThreadedEnding {
  fn dilated(millis: u64) -> Duration {
    TestKitSettings::new().dilated(Duration::from_millis(millis))
  }

  fn new(init: &str) -> Self {
    let factory = WorkerPool::thread_pool_factory();
    let guardian = WorkerPool::new_open(Arc::clone(&factory));
    let listener = WorkerPool::new_open(Arc::clone(&factory));
    let others = WorkerPool::new_open(factory);
    let mut dispatchers = Dispatchers::with_defaults();
    for (id, pool) in [
      (GUARDIAN, &guardian),
      (LISTENER, &listener),
      (DEFAULT_DISPATCHER_ID, &others),
      (INTERNAL_DISPATCHER_ID, &others),
    ] {
      dispatchers = dispatchers.with_executor(id, Arc::new(pool.clone()), Throughput::new(1));
    }
    let logging = LoggingSettings::defaults().with_log_level(LogLevel::Error);
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(logging);
    let setup = setup.with_setup(dispatchers);
    let record = Record::default();
    let behavior = guardian_behavior(&record);
    let props = Props::empty().with_dispatcher_from_config(GUARDIAN);
    let system =
      ActorSystem::with_setup_and_props(behavior, "GuardianEndThreads", Arc::new(ChannelBoundary::new()), setup, props);
    system.classic().set_event_sink(Arc::new(record.clone()));
    let has_stopped = Arc::<AtomicBool>::default();
    let hearing = (record.clone(), Arc::clone(&has_stopped));
    let listener_props =
      ClassicProps::new(move || Listener { record: hearing.0.clone(), has_stopped: Arc::clone(&hearing.1) });
    let hears = system.classic().downgrade().system_actor_of(listener_props.with_dispatcher(LISTENER), "listener");
    let hears = hears.expect("a free name");
    let limit = Self::dilated(10_000);
    let deadline = Instant::now() + limit;
    while guardian.has_pending() || listener.has_pending() || others.has_pending() {
      assert!(Instant::now() < deadline, "the threaded system does not settle after start");
      assert!(
        guardian.wait_idle(limit) && listener.wait_idle(limit) && others.wait_idle(limit),
        "worker threads settle after start"
      );
    }
    guardian.close();
    listener.close();
    others.close();
    let listener_may_miss = init == "initTakesNoTurn";
    Self { guardian, listener, others, system, hears, has_stopped, words: 0, listener_may_miss, record }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let limit = Self::dilated(10_000);
    match step.action_taken() {
      | "tells" => {
        let message = step.nondet_pick("message").ok_or_else(|| io::Error::other("the step picks a message"))?;
        let message = String::deserialize(message.clone())?;
        self.words += i64::from(message != "stop");
        self.system.tell(Told { message, word: self.words, listener: self.hears.clone() });
      },
      | "asks" => {
        drop(self.system.terminate());
        if !self.others.drain(limit) {
          return Err(io::Error::other("others did not settle after asks").into());
        }
      },
      | "runsGuardian" => {
        if !self.guardian.run_one(limit) {
          return Err(io::Error::other("the guardian has no run, or it did not end").into());
        }
      },
      | "runsSystem" => {
        if !self.others.drain(limit) {
          return Err(io::Error::other("others did not settle after runsSystem").into());
        }
      },
      | "runsListener" => {
        let is_missing = self.listener_may_miss && !self.listener.has_pending();
        if !is_missing && !self.listener.run_one(limit) {
          return Err(io::Error::other("the listener has no run, or it did not end").into());
        }
        if self.has_stopped.load(Ordering::Acquire) {
          if !self.others.drain(limit) {
            return Err(io::Error::other("others did not settle after listener stopped").into());
          }
          drop(self.system.when_terminated().try_await_result(limit));
        }
      },
      | "over" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observed(&self) -> Observed {
    let shutdown = self.system.classic().extension(&CoordinatedShutdownId).ok();
    let reason = shutdown.and_then(|shutdown| shutdown.shutdown_reason()).map(|reason| reason as Arc<dyn Any>);
    Observed {
      shut_down: reason.is_some_and(|reason| reason.is::<ActorSystemTerminateReason>()),
      ended: self.system.when_terminated().is_completed(),
      ..self.record.0.lock().unwrap().clone()
    }
  }
}

impl Drop for ThreadedEnding {
  fn drop(&mut self) {
    let limit = Self::dilated(10_000);
    self.guardian.open();
    self.listener.open();
    self.others.open();
    drop(self.system.terminate());
    drop(self.system.when_terminated().try_await_result(limit));
  }
}

struct ThreadedReplay(Option<ThreadedEnding>);

impl ReplayDriver for ThreadedReplay {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken().starts_with("init") {
      self.0 = None;
      self.0 = Some(ThreadedEnding::new(step.action_taken()));
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?.step(step)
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
    let ending = replay.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(ending.observed())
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
      &(Config { test_name: format!("guardian_end_threads {init}"), gen_config }),
      recorder,
    )
  } else {
    run_test(recorder, Config { test_name: format!("guardian_end_threads {init}"), gen_config })
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_end_matches_quint_spec_on_threads() {
  let walks = replay_on_threads("init");
  assert!(walks.divergences.is_empty(), "the threaded system diverges at {:?}", walks.divergences);
  let actions = ["init", "tells", "asks", "runsGuardian", "runsSystem", "runsListener", "over"];
  assert_eq!(walks.actions, BTreeSet::from(actions.map(str::to_owned)), "the walks take every action");
}

/// Each broken rule must part from the worker-driven multi-thread system at the
/// exact diverging action and state fields.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_end_rejects_each_mutant_on_threads() {
  type Way = (&'static str, &'static [&'static str]);
  let mutants: [(&str, &[Way]); 3] = [
    ("initOnlyStops", &[("runsGuardian", &["shutDown"])]),
    ("initRethrows", &[("runsGuardian", &["failed"])]),
    ("initTakesNoTurn", &[("runsListener", &["ended"]), ("runsListener", &["ended", "heard"])]),
  ];
  for (init, ways) in mutants {
    let ways = ways.iter().map(|&(action, fields)| (action.to_owned(), fields.iter().map(|&f| f.to_owned()).collect()));
    assert_eq!(replay_on_threads(init).divergences, ways.collect(), "`{init}` on threads");
  }
}
