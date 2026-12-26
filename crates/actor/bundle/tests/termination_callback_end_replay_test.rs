// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/termination_callback_end_contract.qnt` (#707, #836,
//! #1860, #578, #2446) via `quint-connect` against a real `ActorSystem`.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::result;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/termination_callback_end_contract.qnt";
const SEED: &str = "0x707";
const DISPATCHER_LOG_SOURCE: &str = "org.apache.pekko.dispatch.Dispatcher";
const FAILING_CALLBACK: &str = "cbFail";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  input: String,
  notified: Vec<String>,
  completed: bool,
  wakes: usize,
  registered: Vec<String>,
  ran_callbacks: Vec<String>,
  rejected: Vec<String>,
  reports: usize,
  escaped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedState {
  notified: Vec<String>,
  completed: bool,
  wakes: usize,
  ran_callbacks: Vec<String>,
  rejected: Vec<String>,
  reports: usize,
  escaped: bool,
}

impl From<&ModelState> for ObservedState {
  fn from(state: &ModelState) -> Self {
    Self {
      notified: state.notified.clone(),
      completed: state.completed,
      wakes: state.wakes,
      ran_callbacks: state.ran_callbacks.clone(),
      rejected: state.rejected.clone(),
      reports: state.reports,
      escaped: state.escaped,
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  input: String,
  model: ObservedState,
  system: ObservedState,
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Default)]
struct CallbackFailureReports(Mutex<usize>);

impl EventSink for CallbackFailureReports {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error
      && event.log_source() == DISPATCHER_LOG_SOURCE
      && event.message() == Some(FAILING_CALLBACK)
    {
      *self.0.lock().expect("report count") += 1;
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[derive(Default)]
struct WakeCount(Mutex<usize>);

impl Wake for WakeCount {
  fn wake(self: Arc<Self>) {
    *self.0.lock().expect("wake count") += 1;
  }
}

#[derive(Clone)]
struct Observed {
  notified: Arc<Mutex<Vec<String>>>,
  future: TerminationFuture,
  wakes: Arc<WakeCount>,
  ran_callbacks: Arc<Mutex<Vec<String>>>,
  rejected: Arc<Mutex<Vec<String>>>,
  reports: Arc<CallbackFailureReports>,
  escaped: Arc<Mutex<bool>>,
  divergence: Arc<Mutex<Option<Divergence>>>,
}

impl Observed {
  fn state(&self) -> ObservedState {
    ObservedState {
      notified: self.notified.lock().expect("notified").clone(),
      completed: self.future.is_completed(),
      wakes: *self.wakes.0.lock().expect("wakes"),
      ran_callbacks: self.ran_callbacks.lock().expect("ran_callbacks").clone(),
      rejected: self.rejected.lock().expect("rejected").clone(),
      reports: *self.reports.0.lock().expect("reports"),
      escaped: *self.escaped.lock().expect("escaped"),
    }
  }

  fn register(&self, weak: &WeakActorSystem, name: &str) {
    let owned = name.to_owned();
    let ran = Arc::clone(&self.ran_callbacks);
    let outcome = weak.register_on_termination(move || {
      ran.lock().expect("ran_callbacks").push(owned.clone());
      assert!(owned != FAILING_CALLBACK, "{FAILING_CALLBACK}");
    });
    if outcome.is_err() {
      self.rejected.lock().expect("rejected").push(name.to_owned());
    }
  }

  fn drive(&self, work: impl FnOnce()) {
    if panic::catch_unwind(AssertUnwindSafe(work)).is_err() {
      *self.escaped.lock().expect("escaped") = true;
    }
  }

  fn check(&self, step: &ModelState) {
    let (model, system) = (ObservedState::from(step), self.state());
    let mut slot = self.divergence.lock().expect("divergence");
    if model != system && slot.is_none() {
      *slot = Some(Divergence { input: step.input.clone(), model, system });
    }
  }
}

fn next_inside_callback(script: &Mutex<VecDeque<ModelState>>) -> Option<ModelState> {
  let mut script = script.lock().expect("script");
  let inside = script.front().is_some_and(|next| {
    matches!(next.input.as_str(), "stop_first" | "stop_second" | "stop_user" | "run" | "terminate" | "register")
  });
  if inside {
    script.pop_front()
  } else {
    None
  }
}

fn next_step(script: &Mutex<VecDeque<ModelState>>) -> Option<ModelState> {
  script.lock().expect("script").pop_front()
}

struct World {
  shared: Arc<Mutex<Option<ActorSystem>>>,
  weak: WeakActorSystem,
  first: ActorRef,
  script: Arc<Mutex<VecDeque<ModelState>>>,
  observed: Observed,
}

impl World {
  fn new() -> Self {
    let shared: Arc<Mutex<Option<ActorSystem>>> =
      Arc::new(Mutex::new(Some(ActorSystem::new("TerminationCallbackEndReplay", Arc::new(ChannelBoundary::new())))));
    let reports = Arc::new(CallbackFailureReports::default());
    let (weak, worker, first, second, future) = {
      let mut guard = shared.lock().expect("shared system");
      let system = guard.as_mut().expect("shared system");
      system.set_event_sink(Arc::clone(&reports) as Arc<dyn EventSink>);
      let worker = system.actor_of(Props::new(|| Idle));
      let first = system.function_ref("first", |_: Option<&ActorRef>, _: Message| {});
      let second = system.function_ref("second", |_: Option<&ActorRef>, _: Message| {});
      (system.downgrade(), worker, first, second, system.when_terminated())
    };
    weak.run_until_idle();
    let user_guardian = weak.resolve_actor_ref(&worker.path().parent());

    let wakes = Arc::new(WakeCount::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut polled = future.clone();
    assert!(matches!(Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));
    let observed = Observed {
      notified: Arc::new(Mutex::new(Vec::new())),
      future,
      wakes,
      ran_callbacks: Arc::new(Mutex::new(Vec::new())),
      rejected: Arc::new(Mutex::new(Vec::new())),
      reports,
      escaped: Arc::new(Mutex::new(false)),
      divergence: Arc::new(Mutex::new(None)),
    };

    let script = Arc::new(Mutex::new(VecDeque::new()));
    weak.on_termination({
      let (first, observed, script) = (first.clone(), observed.clone(), Arc::clone(&script));
      let (weak, shared) = (weak.clone(), Arc::clone(&shared));
      move |stopped: &ActorRef| {
        if stopped == &second {
          observed.notified.lock().expect("notified").push("second".to_owned());
          return;
        }
        if stopped != &first {
          return;
        }
        observed.notified.lock().expect("notified").push("first".to_owned());
        while let Some(step) = next_inside_callback(&script) {
          match step.input.as_str() {
            | "stop_first" => {},
            | "stop_second" => weak.stop(&second),
            | "stop_user" => weak.stop(&user_guardian),
            | "run" => weak.run_until_idle(),
            | "terminate" => {
              shared.lock().expect("shared system").as_mut().expect("shared system").terminate();
            },
            | "register" => {
              let name = step.registered.last().expect("registered callback");
              observed.register(&weak, name);
            },
            | other => panic!("unexpected input inside callback: {other}"),
          }
          observed.check(&step);
        }
      }
    });
    Self { shared, weak, first, script, observed }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    let system = self.shared.lock().ok().and_then(|mut guard| guard.take());
    drop(system);
  }
}

/// Captures the Quint states of one `quint-connect` trace so nested callback
/// steps can be replayed synchronously inside `on_termination` and checked at
/// every step.
struct SharedDriver(Arc<Mutex<Vec<ModelState>>>);

#[derive(Debug)]
struct Captured {
  model: Option<ModelState>,
  sink: Option<Arc<Mutex<Vec<ModelState>>>>,
}

impl<'de> Deserialize<'de> for Captured {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|model| Self { model: Some(model), sink: None })
  }
}

impl PartialEq for Captured {
  fn eq(&self, other: &Self) -> bool {
    let ((Some(model), None, None, Some(sink)) | (None, Some(sink), Some(model), None)) =
      (&self.model, &self.sink, &other.model, &other.sink)
    else {
      return true;
    };
    sink.lock().expect("steps").push(model.clone());
    true
  }
}

impl ReplayDriver for SharedDriver {
  type State = Captured;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, _step: &dyn StepView) -> Result {
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SharedDriver {
  type State = Captured;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SharedDriver> for Captured {
  fn from_driver(driver: &SharedDriver) -> Result<Self> {
    Ok(Self { model: None, sink: Some(Arc::clone(&driver.0)) })
  }
}

fn collect_run(run: &str) -> Vec<ModelState> {
  let shared = Arc::new(Mutex::new(Vec::new()));
  let config = Config {
    test_name: format!("termination_callback_end::{run}"),
    gen_config: TestConfig {
      spec: SPEC.to_owned(),
      main: Some("termination_callback_end".to_owned()),
      test: run.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, SharedDriver(Arc::clone(&shared)))
    } else {
      run_test(SharedDriver(Arc::clone(&shared)), config)
    }
  }
  .unwrap_or_else(|err| panic!("quint-connect trace collection failed: {err:#}"));
  let steps = shared.lock().expect("steps").clone();
  steps
}

fn first_divergence(run: &str) -> Option<Divergence> {
  let steps = collect_run(run);
  let (ready, rest) = steps.split_first().expect("run starts with init");
  assert_eq!(ready.input, "ready");

  let world = World::new();
  world.observed.check(ready);
  world.script.lock().expect("script").extend(rest.iter().cloned());
  while let Some(step) = next_step(&world.script) {
    match step.input.as_str() {
      | "stop_first" => {
        world.script.lock().expect("script").push_front(step);
        world.weak.stop(&world.first);
      },
      | "return" => world.observed.check(&step),
      | "register" => {
        let name = step.registered.last().expect("registered callback");
        world.observed.register(&world.weak, name);
        world.observed.check(&step);
      },
      | "register_after_end" => {
        world.observed.register(&world.weak, "cbLate");
        world.observed.check(&step);
      },
      | "drive" => {
        world.observed.drive(|| world.weak.run_until_idle());
        world.observed.check(&step);
      },
      | other => panic!("unexpected input outside callback: {other}"),
    }
  }
  let divergence = world.observed.divergence.lock().expect("divergence").take();
  drop(world);
  divergence
}

#[test]
#[ignore = "quint-connect MBT"]
fn termination_callback_end_replays_positive_runs() {
  for run in [
    "endFromACallbackTest",
    "endFromACallbackWithoutASiblingTest",
    "endOnTheNextDriveTest",
    "noEndTest",
    "terminateFromACallbackTest",
    "terminateFromACallbackWithoutASiblingTest",
    "terminateThenGoOnTest",
    "registerOnTerminationReverseOrderTest",
    "registerOnTerminationRejectedAfterEndTest",
    "registerOnTerminationDuringShutdownTest",
    "registerOnTerminationFailureReportedTest",
  ] {
    assert_eq!(first_divergence(run), None, "{run} diverged from real system");
  }
}

#[test]
#[ignore = "quint-connect MBT"]
fn termination_callback_end_rejects_mutants() {
  let terminate_bug =
    first_divergence("bugTerminateCompletesWithoutDriveTest").expect("terminate must not complete without drive");
  assert_eq!(terminate_bug.input, "terminate", "{terminate_bug:?}");
  assert!(terminate_bug.model.completed && !terminate_bug.system.completed, "{terminate_bug:?}");

  let unreported = first_divergence("bugRegisterOnTerminationFailureUnreportedTest").expect("system must report");
  assert_eq!(unreported.input, "drive", "{unreported:?}");
  assert!(unreported.model.reports == 0 && unreported.system.reports == 1, "{unreported:?}");

  let rethrown = first_divergence("bugRegisterOnTerminationFailureRethrownTest").expect("drive must return");
  assert_eq!(rethrown.input, "drive", "{rethrown:?}");
  assert!(rethrown.model.escaped && !rethrown.system.escaped, "{rethrown:?}");

  let fifo = first_divergence("bugRegisterOnTerminationFifoOrderTest").expect("callbacks must run LIFO");
  assert_eq!(fifo.input, "drive", "{fifo:?}");
  assert_eq!(fifo.model.ran_callbacks, vec!["cb1", "cb2"]);
  assert_eq!(fifo.system.ran_callbacks, vec!["cb2", "cb1"]);

  let accepted_late = first_divergence("bugRegisterAfterTerminationAcceptedTest").expect("late callback rejected");
  assert_eq!(accepted_late.input, "register_after_end", "{accepted_late:?}");
  assert!(accepted_late.model.rejected.is_empty() && accepted_late.system.rejected == vec!["cbLate"]);
}
