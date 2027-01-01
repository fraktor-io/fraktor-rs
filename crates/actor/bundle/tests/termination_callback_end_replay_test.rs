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
//! #1860, #578, #2446, #3999) via `quint-connect` against a real `ActorSystem`.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::result;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/termination_callback_end_contract.qnt";
const SEED: &str = "0x707";
const DISPATCHER_LOG_SOURCE: &str = "org.apache.pekko.dispatch.Dispatcher";
const SCHEDULER: &str = "scheduler";
const FAILING_CALLBACKS: [&str; 2] = ["cbFail", "cbFail2"];
const HANDLER_PANIC: &str = "handler at ";
const CLOSE_ERROR: SchedulerCloseError = SchedulerCloseError::TimedOut { timeout: Duration::ZERO };

/// What the log handler does at a report.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Handler {
  Quiet,
  Panicking,
}

/// How `when_terminated` ends.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  Pending,
  Completed,
  HandlerPanic(String),
  CallbackPanic(String),
}

impl Outcome {
  fn of(future: &TerminationFuture) -> Self {
    match future.result() {
      | None => Self::Pending,
      | Some(Ok(_)) => Self::Completed,
      | Some(Err(failure)) => {
        let text = failure.to_string();
        match text.strip_prefix(HANDLER_PANIC) {
          | Some(at) => Self::HandlerPanic(at.to_owned()),
          | None => Self::CallbackPanic(text),
        }
      },
    }
  }
}

/// The `state` of the model. The replay chooses the system by the first two
/// fields, and the system shows the others. `end_started` is what the replay has
/// asked of it: a system tells nobody that its end has started.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  handler: Handler,
  scheduler_fails: bool,
  in_callback: bool,
  end_started: bool,
  stopped: Vec<String>,
  notified: Vec<String>,
  registered: Vec<String>,
  ran_callbacks: Vec<String>,
  rejected: Vec<String>,
  reports: usize,
  outcome: Outcome,
  wakes: usize,
  escaped: bool,
}

impl ModelState {
  fn fields(&self) -> [(&'static str, String); 11] {
    [
      ("inCallback", self.in_callback.to_string()),
      ("endStarted", self.end_started.to_string()),
      ("stopped", format!("{:?}", self.stopped)),
      ("notified", format!("{:?}", self.notified)),
      ("registered", format!("{:?}", self.registered)),
      ("ranCallbacks", format!("{:?}", self.ran_callbacks)),
      ("rejected", format!("{:?}", self.rejected)),
      ("reports", self.reports.to_string()),
      ("outcome", format!("{:?}", self.outcome)),
      ("wakes", self.wakes.to_string()),
      ("escaped", self.escaped.to_string()),
    ]
  }
}

/// One step of a run: what `lastAction` says, and the `state` after it.
#[derive(Clone, Debug)]
struct Played {
  action: String,
  name: Option<String>,
  model: ModelState,
}

impl Played {
  fn callback(&self) -> &str {
    self.name.as_deref().expect("the step names a callback")
  }
}

/// The first step after which the system and the model differ, and the fields
/// that do: the name, the model, the system.
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  fields: Vec<(&'static str, String, String)>,
}

impl Divergence {
  fn new(action: &str, fields: &[(&'static str, &str, &str)]) -> Self {
    let owned = |&(name, model, system): &(&'static str, &str, &str)| (name, model.to_owned(), system.to_owned());
    Self { action: action.to_owned(), fields: fields.iter().map(owned).collect() }
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

/// Counts the reports of the failures that the model knows, and panics in each
/// when the handler is to fail.
struct LogHandler {
  handler: Handler,
  reports: Mutex<usize>,
}

impl EventSink for LogHandler {
  fn publish(&self, event: &dyn LogEvent) {
    let Some(text) = event.message() else {
      return;
    };
    let at = if text == CLOSE_ERROR.to_string() { SCHEDULER } else { text };
    if at != SCHEDULER && !FAILING_CALLBACKS.contains(&at) {
      return;
    }
    if event.level() != LogLevel::Error || event.log_source() != DISPATCHER_LOG_SOURCE {
      return;
    }
    *self.reports.lock().expect("report count") += 1;
    assert!(self.handler == Handler::Quiet, "{HANDLER_PANIC}{at}");
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// How a scheduler fails to stop. Either stands for the throw of Pekko's `close`.
#[derive(Clone, Copy, Debug)]
enum CloseFailure {
  Panic,
  Error,
}

/// A scheduler that fails to stop.
struct FailingScheduler(CloseFailure);

impl Scheduler for FailingScheduler {
  fn schedule_once(
    &self,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown("runs nothing".into()))
  }

  fn schedule_with_fixed_delay(
    &self,
    _: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(interval, task, executor)
  }

  fn close(&self) -> result::Result<(), SchedulerCloseError> {
    match self.0 {
      | CloseFailure::Panic => panic!("{SCHEDULER}"),
      | CloseFailure::Error => Err(CLOSE_ERROR),
    }
  }

  fn max_frequency(&self) -> f64 {
    1.0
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
  weak: WeakActorSystem,
  references: [(&'static str, ActorRef); 2],
  scheduler_fails: bool,
  log_handler: Arc<LogHandler>,
  in_callback: Arc<AtomicBool>,
  end_started: Arc<AtomicBool>,
  notified: Arc<Mutex<Vec<String>>>,
  future: TerminationFuture,
  wakes: Arc<WakeCount>,
  registered: Arc<Mutex<Vec<String>>>,
  ran_callbacks: Arc<Mutex<Vec<String>>>,
  rejected: Arc<Mutex<Vec<String>>>,
  escaped: Arc<Mutex<bool>>,
  divergence: Arc<Mutex<Option<Divergence>>>,
}

impl Observed {
  fn state(&self) -> ModelState {
    let stopped = self.references.iter().filter(|(_, reference)| self.weak.is_actor_terminated(reference));
    ModelState {
      handler: self.log_handler.handler,
      scheduler_fails: self.scheduler_fails,
      in_callback: self.in_callback.load(Ordering::SeqCst),
      end_started: self.end_started.load(Ordering::SeqCst),
      stopped: stopped.map(|(name, _)| (*name).to_owned()).collect(),
      notified: self.notified.lock().expect("notified").clone(),
      registered: self.registered.lock().expect("registered").clone(),
      ran_callbacks: self.ran_callbacks.lock().expect("ran_callbacks").clone(),
      rejected: self.rejected.lock().expect("rejected").clone(),
      reports: *self.log_handler.reports.lock().expect("reports"),
      outcome: Outcome::of(&self.future),
      wakes: *self.wakes.0.lock().expect("wakes"),
      escaped: *self.escaped.lock().expect("escaped"),
    }
  }

  fn register(&self, name: &str) {
    let owned = name.to_owned();
    let ran = Arc::clone(&self.ran_callbacks);
    let outcome = self.weak.register_on_termination(move || {
      ran.lock().expect("ran_callbacks").push(owned.clone());
      assert!(!FAILING_CALLBACKS.contains(&owned.as_str()), "{owned}");
    });
    let list = if outcome.is_ok() { &self.registered } else { &self.rejected };
    list.lock().expect("registrations").push(name.to_owned());
  }

  fn drive(&self) {
    if panic::catch_unwind(AssertUnwindSafe(|| self.weak.run_until_idle())).is_err() {
      *self.escaped.lock().expect("escaped") = true;
    }
  }

  fn check(&self, step: &Played) {
    let (model, system) = (step.model.fields(), self.state().fields());
    let pairs = model.into_iter().zip(system);
    let fields: Vec<_> = pairs
      .filter(|(model, system)| model != system)
      .map(|((name, model), (_, system))| (name, model, system))
      .collect();
    let mut slot = self.divergence.lock().expect("divergence");
    if !fields.is_empty() && slot.is_none() {
      *slot = Some(Divergence { action: step.action.clone(), fields });
    }
  }
}

fn next_inside_callback(script: &Mutex<VecDeque<Played>>) -> Option<Played> {
  let mut script = script.lock().expect("script");
  let inside = script.front().is_some_and(|next| {
    matches!(next.action.as_str(), "StopFirst" | "StopSecond" | "StopUser" | "NestedRun" | "Terminate" | "Register")
  });
  if inside {
    script.pop_front()
  } else {
    None
  }
}

fn next_step(script: &Mutex<VecDeque<Played>>) -> Option<Played> {
  script.lock().expect("script").pop_front()
}

struct World {
  shared: Arc<Mutex<Option<ActorSystem>>>,
  first: ActorRef,
  script: Arc<Mutex<VecDeque<Played>>>,
  observed: Observed,
}

impl World {
  /// Starts the system that `init` of the model chose. A scheduler that fails does so in the way of
  /// `failure`.
  fn new(chosen: &ModelState, failure: CloseFailure) -> Self {
    let mut setup = ActorSystemSetup::empty();
    if chosen.scheduler_fails {
      // The default logger waits for its start with a timer.
      setup = setup
        .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
        .with_setup(SchedulerSetup::new(move |_, _, _| Arc::new(FailingScheduler(failure)) as Arc<dyn Scheduler>));
    }
    let system = ActorSystem::with_setup("TerminationCallbackEndReplay", Arc::new(ChannelBoundary::new()), setup);
    let shared = Arc::new(Mutex::new(Some(system)));
    let log_handler = Arc::new(LogHandler { handler: chosen.handler, reports: Mutex::new(0) });
    let (weak, worker, first, second, future) = {
      let mut guard = shared.lock().expect("shared system");
      let system = guard.as_mut().expect("shared system");
      system.set_event_sink(Arc::clone(&log_handler) as Arc<dyn EventSink>);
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
      weak: weak.clone(),
      references: [("first", first.clone()), ("second", second.clone())],
      scheduler_fails: chosen.scheduler_fails,
      log_handler,
      in_callback: Arc::default(),
      end_started: Arc::default(),
      notified: Arc::new(Mutex::new(Vec::new())),
      future,
      wakes,
      registered: Arc::new(Mutex::new(Vec::new())),
      ran_callbacks: Arc::new(Mutex::new(Vec::new())),
      rejected: Arc::new(Mutex::new(Vec::new())),
      escaped: Arc::new(Mutex::new(false)),
      divergence: Arc::new(Mutex::new(None)),
    };

    let script = Arc::new(Mutex::new(VecDeque::new()));
    weak.on_termination({
      let (first, observed, script, shared) =
        (first.clone(), observed.clone(), Arc::clone(&script), Arc::clone(&shared));
      move |stopped: &ActorRef| {
        if stopped == &second {
          observed.notified.lock().expect("notified").push("second".to_owned());
          return;
        }
        if stopped != &first {
          return;
        }
        observed.in_callback.store(true, Ordering::SeqCst);
        observed.notified.lock().expect("notified").push("first".to_owned());
        while let Some(step) = next_inside_callback(&script) {
          match step.action.as_str() {
            | "StopFirst" => {},
            | "StopSecond" => observed.weak.stop(&second),
            | "StopUser" => {
              observed.end_started.store(true, Ordering::SeqCst);
              observed.weak.stop(&user_guardian);
            },
            | "NestedRun" => observed.weak.run_until_idle(),
            | "Terminate" => {
              observed.end_started.store(true, Ordering::SeqCst);
              shared.lock().expect("shared system").as_mut().expect("shared system").terminate();
            },
            | "Register" => observed.register(step.callback()),
            | other => panic!("unexpected action inside callback: {other}"),
          }
          observed.check(&step);
        }
        observed.in_callback.store(false, Ordering::SeqCst);
      }
    });
    Self { shared, first, script, observed }
  }

  fn play(&self, step: Played) {
    match step.action.as_str() {
      | "StopFirst" => {
        self.script.lock().expect("script").push_front(step);
        self.observed.weak.stop(&self.first);
        return;
      },
      | "CallbackReturns" => {},
      | "Register" | "RegisterAfterEnd" => self.observed.register(step.callback()),
      | "Drive" => self.observed.drive(),
      | other => panic!("unexpected action outside callback: {other}"),
    }
    self.observed.check(&step);
  }
}

impl Drop for World {
  fn drop(&mut self) {
    let system = self.shared.lock().ok().and_then(|mut guard| guard.take());
    drop(system);
  }
}

/// The steps of one `quint-connect` trace. They are collected first, so that
/// the steps inside the notice can be played in it and checked one by one.
#[derive(Debug, Default)]
struct Trace {
  action: Option<(String, Option<String>)>,
  steps: Vec<Played>,
}

struct SharedDriver(Arc<Mutex<Trace>>);

#[derive(Debug)]
struct Captured {
  model: Option<ModelState>,
  sink: Option<Arc<Mutex<Trace>>>,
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
    let mut trace = sink.lock().expect("trace");
    if let Some((action, name)) = trace.action.take() {
      trace.steps.push(Played { action, name, model: model.clone() });
    }
    true
  }
}

impl ReplayDriver for SharedDriver {
  type State = Captured;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let name = step.nondet_pick("name").map(|name| String::deserialize(name.clone())).transpose()?;
    self.0.lock().expect("trace").action = Some((step.action_taken().to_owned(), name));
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

fn collect_run(run: &str) -> Vec<Played> {
  let shared = Arc::new(Mutex::new(Trace::default()));
  let config = TestRunner {
    test_name: format!("termination_callback_end_contract::{run}"),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some("termination_callback_end_contract".to_owned()),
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
  let steps = shared.lock().expect("trace").steps.clone();
  steps
}

/// Plays `run` once for each way in which a scheduler fails to stop. The model knows one failure,
/// so both have to part from it alike.
fn first_divergence(run: &str) -> Option<Divergence> {
  let steps = collect_run(run);
  let [panicked, returned] =
    [CloseFailure::Panic, CloseFailure::Error].map(|failure| divergence_of(run, &steps, failure));
  assert_eq!(panicked, returned, "{run} ends alike for a scheduler that panics and for one that returns an error");
  panicked
}

fn divergence_of(run: &str, steps: &[Played], failure: CloseFailure) -> Option<Divergence> {
  let (ready, rest) = steps.split_first().expect("run starts with init");
  assert_eq!(ready.action, "Ready");
  assert!(rest.len() > 2, "{run} plays {} steps only", rest.len());

  let world = World::new(&ready.model, failure);
  world.observed.check(ready);
  world.script.lock().expect("script").extend(rest.iter().cloned());
  while let Some(step) = next_step(&world.script) {
    world.play(step);
  }
  let divergence = world.observed.divergence.lock().expect("divergence").take();
  drop(world);
  divergence
}

#[test]
#[ignore = "quint-connect MBT"]
fn termination_callback_end_replays_positive_runs() {
  let runs = [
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
    "schedulerFailureReportedTest",
    "handlerWithoutAReportTest",
    "handlerPanicFailsTheEndTest",
    "handlerPanicInANestedRunTest",
    "lastHandlerPanicFailsTheEndTest",
    "handlerPanicAtSchedulerFailsTheEndTest",
    "handlerPanicAtSchedulerComesLastTest",
  ];
  let diverged: Vec<_> = runs.into_iter().filter_map(|run| first_divergence(run).map(|at| (run, at))).collect();
  assert_eq!(diverged, [], "the system follows the model");
}

/// Each broken run parts from the system at its own action, in its own fields.
#[test]
#[ignore = "quint-connect MBT"]
fn termination_callback_end_rejects_mutants() {
  for (run, action, fields) in [
    (
      "bugTerminateCompletesWithoutDriveTest",
      "Terminate",
      &[("outcome", "Completed", "Pending"), ("wakes", "1", "0")][..],
    ),
    ("bugRegisterOnTerminationFailureUnreportedTest", "Drive", &[("reports", "0", "1")]),
    ("bugRegisterOnTerminationFailureRethrownTest", "Drive", &[("escaped", "true", "false")]),
    ("bugRegisterOnTerminationFifoOrderTest", "Drive", &[("ranCallbacks", r#"["cb1", "cb2"]"#, r#"["cb2", "cb1"]"#)]),
    (
      "bugRegisterAfterTerminationAcceptedTest",
      "RegisterAfterEnd",
      &[("registered", r#"["cb1", "cbLate"]"#, r#"["cb1"]"#), ("rejected", "[]", r#"["cbLate"]"#)],
    ),
    ("bugHandlerPanicLostTest", "Drive", &[("outcome", "Completed", r#"HandlerPanic("cbFail")"#)]),
    ("bugHandlerPanicAtSchedulerLostTest", "Drive", &[("outcome", "Completed", r#"HandlerPanic("scheduler")"#)]),
    (
      "bugCallbackPanicFailsTheEndTest",
      "Drive",
      &[("outcome", r#"CallbackPanic("cbFail")"#, r#"HandlerPanic("cbFail")"#)],
    ),
    ("bugHandlerPanicStopsTheCallbacksTest", "Drive", &[("ranCallbacks", r#"["cbFail"]"#, r#"["cbFail", "cb1"]"#)]),
    (
      "bugFirstHandlerPanicFailsTheEndTest",
      "Drive",
      &[("outcome", r#"HandlerPanic("cbFail2")"#, r#"HandlerPanic("cbFail")"#)],
    ),
  ] {
    let expected = Divergence::new(action, fields);
    assert_eq!(first_divergence(run), Some(expected), "{run} differs from the system after `{action}`");
  }
}
