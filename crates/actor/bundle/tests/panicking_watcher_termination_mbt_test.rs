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
//! `crates/actor/kernel/specs/interface/panicking_watcher_termination_contract.qnt` (#2657).

use std::{
  cell::RefCell,
  collections::BTreeMap,
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::{configuration::FatalErrorSettings, termination::TerminationFuture, ActorSystem},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/panicking_watcher_termination_contract.qnt";
const SEED: &str = "0x2657";

struct StopSelfOrRecord {
  received: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for StopSelfOrRecord {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"stop") {
      let me = context.self_ref();
      context.stop(&me);
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
    }
    Ok(())
  }
}

struct DaemonActor {
  post_stopped: Arc<AtomicBool>,
}

impl Actor for DaemonActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stopped.store(true, Ordering::SeqCst);
    Ok(())
  }
}

struct NoCatcherBoundary {
  inner: ChannelBoundary,
}

impl ShardBoundary for NoCatcherBoundary {
  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn is_closed(&self) -> bool {
    self.inner.is_closed()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ComparedState {
  system_alive: bool,
  first_terminated: bool,
  sibling_alive: bool,
  when_terminated_completed: bool,
  termination_callbacks: i64,
  system_daemon_post_stopped: bool,
  unwound_to_caller: bool,
  last_action: String,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl ComparedState {
  fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if self.system_alive != other.system_alive {
      fields.push("systemAlive");
    }
    if self.first_terminated != other.first_terminated {
      fields.push("firstTerminated");
    }
    if self.sibling_alive != other.sibling_alive {
      fields.push("siblingAlive");
    }
    if self.when_terminated_completed != other.when_terminated_completed {
      fields.push("whenTerminatedCompleted");
    }
    if self.termination_callbacks != other.termination_callbacks {
      fields.push("terminationCallbacks");
    }
    if self.system_daemon_post_stopped != other.system_daemon_post_stopped {
      fields.push("systemDaemonPostStopped");
    }
    if self.unwound_to_caller != other.unwound_to_caller {
      fields.push("unwoundToCaller");
    }
    if self.last_action != other.last_action {
      fields.push("lastAction");
    }
    fields
  }
}

struct Harness {
  system: ActorSystem,
  first: ActorRef,
  second: ActorRef,
  received: Arc<Mutex<Vec<&'static str>>>,
  callbacks: Arc<AtomicUsize>,
  daemon_post_stopped: Arc<AtomicBool>,
  terminated: TerminationFuture,
  unwound_to_caller: bool,
  last_action: String,
}

impl Harness {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
    let mut system = ActorSystem::with_setup("WatchPanicMbt", Arc::new(ChannelBoundary::new()), setup);
    let callbacks = Arc::new(AtomicUsize::new(0));
    system
      .register_on_termination({
        let callbacks = Arc::clone(&callbacks);
        move || {
          callbacks.fetch_add(1, Ordering::SeqCst);
        }
      })
      .expect("live system accepts termination callback");
    let daemon_post_stopped = Arc::new(AtomicBool::new(false));
    let _daemon = system
      .system_actor_of(
        Props::new({
          let daemon_post_stopped = Arc::clone(&daemon_post_stopped);
          move || DaemonActor { post_stopped: Arc::clone(&daemon_post_stopped) }
        }),
        "daemon",
      )
      .expect("free daemon name");
    let received = Arc::new(Mutex::new(Vec::new()));
    let first = system
      .actor_of_named(
        Props::new({
          let received = Arc::clone(&received);
          move || StopSelfOrRecord { received: Arc::clone(&received) }
        }),
        "first",
      )
      .expect("free name");
    let second = system
      .actor_of_named(
        Props::new({
          let received = Arc::clone(&received);
          move || StopSelfOrRecord { received: Arc::clone(&received) }
        }),
        "second",
      )
      .expect("free name");
    let panicking_watcher = system.function_ref("panicking-watcher", |_: Option<&ActorRef>, _: Message| {
      panic!("watcher boom");
    });
    system.watch(&panicking_watcher, &first);
    let user_path = ActorPath::from_string("fraktor://WatchPanicMbt/user").expect("valid path");
    let user = system.resolve_actor_ref(&user_path);
    let user_watcher = system.function_ref("user-panicking-watcher", |_: Option<&ActorRef>, _: Message| {
      panic!("user watcher boom");
    });
    system.watch(&user_watcher, &user);
    system.run_until_idle();
    let terminated = system.when_terminated();
    Self {
      system,
      first,
      second,
      received,
      callbacks,
      daemon_post_stopped,
      terminated,
      unwound_to_caller: false,
      last_action: String::from("init"),
    }
  }

  fn run_without_catcher(&mut self) {
    let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
    let boundary = Arc::new(NoCatcherBoundary { inner: ChannelBoundary::new() });
    let mut system = ActorSystem::with_setup("WatchPanicNoCatcherMbt", boundary, setup);
    let callbacks = Arc::new(AtomicUsize::new(0));
    system
      .register_on_termination({
        let callbacks = Arc::clone(&callbacks);
        move || {
          callbacks.fetch_add(1, Ordering::SeqCst);
        }
      })
      .expect("live system accepts termination callback");
    let daemon_post_stopped = Arc::new(AtomicBool::new(false));
    let _daemon = system
      .system_actor_of(
        Props::new({
          let daemon_post_stopped = Arc::clone(&daemon_post_stopped);
          move || DaemonActor { post_stopped: Arc::clone(&daemon_post_stopped) }
        }),
        "daemon",
      )
      .expect("free daemon name");
    let received = Arc::new(Mutex::new(Vec::new()));
    let first = system
      .actor_of_named(
        Props::new({
          let received = Arc::clone(&received);
          move || StopSelfOrRecord { received: Arc::clone(&received) }
        }),
        "first",
      )
      .expect("free name");
    let second = system
      .actor_of_named(
        Props::new({
          let received = Arc::clone(&received);
          move || StopSelfOrRecord { received: Arc::clone(&received) }
        }),
        "second",
      )
      .expect("free name");
    let panicking_watcher = system.function_ref("panicking-watcher", |_: Option<&ActorRef>, _: Message| {
      panic!("fatal watcher boom");
    });
    system.watch(&panicking_watcher, &first);
    system.run_until_idle();
    let terminated = system.when_terminated();
    system.stop(&first);
    let unwound = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();
    system.run_until_idle();
    self.system = system;
    self.first = first;
    self.second = second;
    self.received = received;
    self.callbacks = callbacks;
    self.daemon_post_stopped = daemon_post_stopped;
    self.terminated = terminated;
    self.unwound_to_caller = unwound;
    self.last_action = String::from("stop_watched_without_catcher");
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "stopWatchedWithCatcher" | "mutantCatcherLeavesActorInTable" => {
        self.first.tell("stop", self.first.no_sender());
        self.unwound_to_caller = catch_unwind(AssertUnwindSafe(|| self.system.run_until_idle())).is_err();
        self.last_action = String::from("stop_watched_with_catcher");
      },
      | "deliverToSibling" => {
        let before = self.received.lock().unwrap().len();
        self.second.tell("ping", self.second.no_sender());
        self.system.run_until_idle();
        assert_eq!(self.received.lock().unwrap().len(), before + 1, "sibling must handle message");
        self.unwound_to_caller = false;
        self.last_action = String::from("deliver_to_sibling");
      },
      | "terminateWithPanickingUserWatcher" | "mutantUserWatcherStallsTermination" => {
        self.unwound_to_caller = catch_unwind(AssertUnwindSafe(|| self.system.terminate_and_run())).is_err();
        self.last_action = String::from("terminate_with_panicking_user_watcher");
      },
      | "stopWatchedWithoutCatcher" | "mutantCatcherlessSwallowsPanic" => {
        self.run_without_catcher();
      },
      | "stayTerminated" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
  }

  fn observe(&self) -> ComparedState {
    ComparedState {
      system_alive: !self.system.is_terminated(),
      first_terminated: self.system.is_actor_terminated(&self.first),
      sibling_alive: !self.system.is_actor_terminated(&self.second),
      when_terminated_completed: self.terminated.is_completed(),
      termination_callbacks: self.callbacks.load(Ordering::SeqCst) as i64,
      system_daemon_post_stopped: self.daemon_post_stopped.load(Ordering::SeqCst),
      unwound_to_caller: self.unwound_to_caller,
      last_action: self.last_action.clone(),
      trail: None,
    }
  }
}

#[derive(Debug, Default)]
struct Trail {
  step_index: usize,
  last_action: String,
  steps_replayed: usize,
  differences: BTreeMap<(usize, String), Vec<&'static str>>,
}

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let (model, actual, trail) = match (&self.trail, &other.trail) {
      | (Some(trail), None) => (other, self, trail),
      | (None, Some(trail)) => (self, other, trail),
      | _ => return self.differing_fields(other).is_empty(),
    };
    let mut trail = trail.borrow_mut();
    let fields = model.differing_fields(actual);
    if !fields.is_empty() {
      let key = (trail.step_index, trail.last_action.clone());
      trail.differences.insert(key, fields);
    }
    true
  }
}

#[derive(Default)]
struct ReplayDriver {
  harness: Option<Harness>,
  trail: Rc<RefCell<Trail>>,
}

impl ItfReplayDriver for ReplayDriver {
  type State = ComparedState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "init" {
      self.harness = Some(Harness::new());
      let mut trail = self.trail.borrow_mut();
      trail.step_index = 0;
      trail.last_action = step.action_taken().to_owned();
    } else {
      {
        let mut trail = self.trail.borrow_mut();
        trail.step_index += 1;
        trail.steps_replayed += 1;
        trail.last_action = step.action_taken().to_owned();
      }
      self.harness.as_mut().expect("init before step").apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayDriver {
  type State = ComparedState;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<ReplayDriver> for ComparedState {
  fn from_driver(driver: &ReplayDriver) -> QuintResult<Self> {
    let mut state = driver.harness.as_ref().map(Harness::observe).unwrap_or_default();
    state.trail = Some(Rc::clone(&driver.trail));
    Ok(state)
  }
}

fn replay_action(step_action: &str, max_samples: usize, max_steps: usize) -> Trail {
  let driver = ReplayDriver::default();
  let trail = Rc::clone(&driver.trail);
  let config = TestRunner {
    test_name: format!("panicking_watcher_termination {step_action}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("panicking_watcher_termination_contract")),
      init: Some(String::from("init")),
      step: Some(String::from(step_action)),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: String::from(SEED),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step_action} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn panicking_watcher_termination_matches_quint() {
  let without_catcher = replay_action("stopWatchedWithoutCatcher", 1, 1);
  assert_eq!(without_catcher.steps_replayed, 1, "catcherless watcher step must replay");
  assert_eq!(
    without_catcher.differences,
    BTreeMap::new(),
    "catcherless replay diverged: {:?}",
    without_catcher.differences
  );

  let random = replay_action("step", 8, 4);
  assert!(random.steps_replayed >= 8, "random trace must replay steps");
  assert_eq!(random.differences, BTreeMap::new(), "random replay diverged: {:?}", random.differences);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn panicking_watcher_termination_rejects_mutants() {
  let mutants = [
    ("mutantCatcherLeavesActorInTable", vec!["firstTerminated"]),
    (
      "mutantUserWatcherStallsTermination",
      vec!["whenTerminatedCompleted", "terminationCallbacks", "systemDaemonPostStopped"],
    ),
    ("mutantCatcherlessSwallowsPanic", vec!["unwoundToCaller"]),
  ];
  for (action, fields) in mutants {
    let trail = replay_action(action, 1, 1);
    let expected = BTreeMap::from([((1, String::from(action)), fields)]);
    assert_eq!(trail.differences, expected, "{action}: mutant divergence must match step, action, and fields");
  }
}
