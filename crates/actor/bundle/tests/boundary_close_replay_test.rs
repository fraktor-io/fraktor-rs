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

//! Replays `../kernel/specs/interface/boundary_close_contract.qnt` (#635, #3999) via `quint-connect`
//! against a real `ActorSystem` whose shard boundary's `close` panics or returns, and whose log
//! handler may panic at the report of it.

use core::time::Duration;
use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::result;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/boundary_close_contract.qnt";
const SEED: &str = "0x635";
const HANDLER_PANIC: &str = "the log handler fails at the report";

struct CloseFailingBoundary {
  transport: ChannelBoundary,
  attempts: AtomicUsize,
  fails: bool,
  catches: bool,
}

impl CloseFailingBoundary {
  fn attempts(&self) -> usize {
    self.attempts.load(Ordering::SeqCst)
  }
}

impl ShardBoundary for CloseFailingBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    if self.catches {
      self.transport.failure_catcher()
    } else {
      None
    }
  }

  fn close(&self) {
    self.attempts.fetch_add(1, Ordering::SeqCst);
    assert!(!self.fails, "the boundary's close is interrupted");
  }
}

#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<String>>,
  panics: bool,
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error
      && event.message().is_some_and(|text| text.contains("the shard boundary failed to close"))
    {
      self
        .errors
        .lock()
        .expect("the sink lock is not poisoned")
        .push(event.message().expect("the event carries a message").to_string());
      assert!(!self.panics, "{HANDLER_PANIC}");
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct Released {
  name: &'static str,
  count: Arc<AtomicUsize>,
  released_order: Arc<Mutex<Vec<&'static str>>>,
}

impl Drop for Released {
  fn drop(&mut self) {
    self.count.fetch_add(1, Ordering::SeqCst);
    self.released_order.lock().expect("released_order").push(self.name);
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  input: String,
  catches: bool,
  close_fails: bool,
  handler_panics: bool,
  close_attempts: usize,
  caller_unwound: bool,
  completed: bool,
  failed_with: String,
  callback_runs: usize,
  errors: usize,
  held: Vec<String>,
  released: Vec<String>,
}

impl Observed {
  fn diff(&self, system: &Self) -> String {
    let mut parts = Vec::new();
    if self.close_attempts != system.close_attempts {
      parts.push(format!("close_attempts={} (model {})", system.close_attempts, self.close_attempts));
    }
    if matches!(self.input.as_str(), "terminate" | "drop") && self.caller_unwound != system.caller_unwound {
      parts.push(format!("caller_unwound={} (model {})", system.caller_unwound, self.caller_unwound));
    }
    if self.completed != system.completed {
      parts.push(format!("completed={} (model {})", system.completed, self.completed));
    }
    if self.failed_with != system.failed_with {
      parts.push(format!("failed_with={} (model {})", system.failed_with, self.failed_with));
    }
    if self.callback_runs != system.callback_runs {
      parts.push(format!("callback_runs={} (model {})", system.callback_runs, self.callback_runs));
    }
    if self.errors != system.errors {
      parts.push(format!("errors={} (model {})", system.errors, self.errors));
    }
    if self.held != system.held {
      parts.push(format!("held={:?} (model {:?})", system.held, self.held));
    }
    if self.released != system.released {
      parts.push(format!("released={:?} (model {:?})", system.released, self.released));
    }
    parts.join(", ")
  }
}

struct World {
  boundary: Arc<CloseFailingBoundary>,
  system: Option<ActorSystem>,
  ended: TerminationFuture,
  target: ActorRef,
  sender: ActorRef,
  sink: Arc<ErrorSink>,
  callback_runs: Arc<AtomicUsize>,
  payloads: BTreeMap<&'static str, Arc<AtomicUsize>>,
  order: Vec<&'static str>,
  released_order: Arc<Mutex<Vec<&'static str>>>,
  unwound: bool,
  last_input: String,
}

impl World {
  fn new(catches: bool, fails: bool, handler_panics: bool) -> Self {
    let boundary = Arc::new(CloseFailingBoundary {
      transport: ChannelBoundary::new(),
      attempts: AtomicUsize::new(0),
      fails,
      catches,
    });
    let mut system = ActorSystem::new("BoundaryCloseReplay", boundary.clone());
    let sink = Arc::new(ErrorSink { panics: handler_panics, ..ErrorSink::default() });
    system.set_event_sink(sink.clone());
    let target = system.guardian();
    let sender = system.dead_letters();
    system.run_until_idle();
    let ended = system.when_terminated();
    Self {
      boundary,
      system: Some(system),
      ended,
      target,
      sender,
      sink,
      callback_runs: Arc::new(AtomicUsize::new(0)),
      payloads: BTreeMap::new(),
      order: Vec::new(),
      released_order: Arc::new(Mutex::new(Vec::new())),
      unwound: false,
      last_input: "configure".to_owned(),
    }
  }

  fn send(&mut self, name: &'static str) {
    let count = Arc::new(AtomicUsize::new(0));
    self.payloads.insert(name, Arc::clone(&count));
    self.order.push(name);
    let payload = Released { name, count, released_order: Arc::clone(&self.released_order) };
    self.target.tell(payload, self.sender.clone());
  }

  /// Names whose panic the end failed with, and quotes one that nobody of the model raises.
  fn failed_with(&self) -> String {
    match self.ended.result() {
      | None | Some(Ok(_)) => "none".to_owned(),
      | Some(Err(failure)) if failure.to_string() == HANDLER_PANIC => "handler".to_owned(),
      | Some(Err(failure)) => format!("`{failure}`"),
    }
  }

  fn observe(&self) -> Observed {
    let mut held = Vec::new();
    for &name in &self.order {
      let count = self.payloads[name].load(Ordering::SeqCst);
      if count == 0 {
        held.push(name.to_owned());
      } else {
        assert_eq!(count, 1, "{name} must be released once");
      }
    }
    let released = self.released_order.lock().expect("released_order").iter().map(|s| (*s).to_owned()).collect();
    Observed {
      input: self.last_input.clone(),
      catches: self.boundary.catches,
      close_fails: self.boundary.fails,
      handler_panics: self.sink.panics,
      close_attempts: self.boundary.attempts(),
      caller_unwound: self.unwound,
      completed: self.ended.is_completed(),
      failed_with: self.failed_with(),
      callback_runs: self.callback_runs.load(Ordering::SeqCst),
      errors: self.sink.errors.lock().expect("sink lock").len(),
      held,
      released,
    }
  }
}

#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<Option<(String, String)>>>);

#[derive(Debug)]
struct Compared {
  observed: Option<Observed>,
  trail: Option<Trail>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Observed::deserialize(deserializer).map(|observed| Self { observed: Some(observed), trail: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, system) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(model), Some(seen), Some(trail)) = (&model.observed, &system.observed, &system.trail) {
      let diff = model.diff(seen);
      if !diff.is_empty() {
        let mut slot = trail.0.borrow_mut();
        if slot.is_none() {
          *slot = Some((model.input.clone(), diff));
        }
      }
    }
    true
  }
}

struct Replay {
  world: Option<World>,
  trail: Trail,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} missing `{name}`", step.action_taken()));
  T::deserialize(value.clone()).expect("decode nondet pick")
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Ready" => {
        self.world = None;
      },
      | "Configure" => {
        let catches = pick::<bool>(step, "catches");
        let close_fails = pick::<bool>(step, "closeFails");
        let handler_panics = pick::<bool>(step, "handlerPanics");
        self.world = Some(World::new(catches, close_fails, handler_panics));
      },
      | "RegisterCallback" => {
        let world = self.world.as_mut().expect("configured");
        let counter = Arc::clone(&world.callback_runs);
        world
          .system
          .as_mut()
          .expect("system alive")
          .register_on_termination(move || {
            counter.fetch_add(1, Ordering::SeqCst);
          })
          .expect("running system accepts callback");
        world.last_input = "register_callback".to_owned();
      },
      | "SendBefore" => {
        let world = self.world.as_mut().expect("configured");
        world.send("pre");
        world.last_input = "send_before".to_owned();
      },
      | "SendAfter" => {
        let world = self.world.as_mut().expect("configured");
        world.send("post");
        world.last_input = "send_after".to_owned();
      },
      | "Terminate" => {
        let world = self.world.as_mut().expect("configured");
        let system = world.system.as_mut().expect("system alive");
        world.unwound = catch_unwind(AssertUnwindSafe(|| {
          system.terminate_and_run();
        }))
        .is_err();
        world.last_input = "terminate".to_owned();
      },
      | "Drive" => {
        let world = self.world.as_mut().expect("configured");
        let system = world.system.as_mut().expect("system alive");
        catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect("drive after end does not unwind");
        world.unwound = false;
        world.last_input = "drive".to_owned();
      },
      | "DropSystem" => {
        let world = self.world.as_mut().expect("configured");
        let system = world.system.take().expect("dropped once");
        world.unwound = catch_unwind(AssertUnwindSafe(move || drop(system))).is_err();
        world.last_input = "drop".to_owned();
      },
      | "Idle" => {},
      | other => panic!("unexpected boundary_close action: {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    Ok(Self { observed: replay.world.as_ref().map(World::observe), trail: Some(replay.trail.clone()) })
  }
}

fn replay_named(run: &str) -> Option<(String, String)> {
  let trail = Trail::default();
  let replay = Replay { world: None, trail: trail.clone() };
  let config = Config {
    test_name: format!("boundary_close::{run}"),
    gen_config: TestConfig {
      spec: SPEC.to_owned(),
      main: Some("boundary_close".to_owned()),
      test: run.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|err| panic!("boundary_close::{run} failed: {err:#}"));
  let diff = trail.0.borrow().clone();
  diff
}

#[test]
#[ignore = "quint-connect MBT"]
fn boundary_close_replays_random_walks() {
  let trail = Trail::default();
  let replay = Replay { world: None, trail: trail.clone() };
  let config = Config {
    test_name: "boundary_close::walks".to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some("boundary_close".to_owned()),
      init: None,
      step: None,
      max_samples: Some(64),
      max_steps: Some(12),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|err| panic!("boundary_close walks failed: {err:#}"));
  assert_eq!(trail.0.borrow().clone(), None, "random walks diverged");
}

#[test]
#[ignore = "quint-connect MBT"]
fn boundary_close_replays_named_runs() {
  for run in [
    "closeReturnsTest",
    "caughtFailureTest",
    "uncaughtFailureTest",
    "droppedUncaughtFailureTest",
    "droppedCaughtFailureTest",
    "handlerPanicFailsTheEndTest",
    "droppedHandlerPanicTest",
    "handlerWithoutAReportTest",
    "uncaughtFailureWithoutAReportTest",
  ] {
    assert_eq!(replay_named(run), None, "{run} diverged from real system");
  }
}

#[test]
#[ignore = "quint-connect MBT"]
fn boundary_close_rejects_mutants() {
  for (run, expected_field) in [
    ("bugCatcherUnwindsTest", "caller_unwound=false (model true)"),
    ("bugCaughtFailureUnloggedTest", "errors=1 (model 0)"),
    ("bugCallbackSkippedTest", "callback_runs=1 (model 0)"),
    ("bugUncaughtCloseNeverCompletesTest", "completed=true (model false)"),
    ("bugHandlerPanicLostTest", "failed_with=handler (model none)"),
  ] {
    let (input, diff) = replay_named(run).unwrap_or_else(|| panic!("{run} must diverge from the real system"));
    assert_eq!(input, "terminate", "{run} diverged at unexpected input {input}: {diff}");
    assert!(diff.contains(expected_field), "{run} diff did not mention `{expected_field}`: {diff}");
  }
}
