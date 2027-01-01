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
//! `crates/actor/kernel/specs/interface/log_stack_trace_contract.qnt` (#2743, #3979, #4051).
//!
//! Each step fails a real actor, takes the cause that its supervisor's decider
//! received, and prints an `Error` event of it: with `StdOutLogger`, and with the
//! `EventSinkRegistry` of the test kit, which prints as Pekko's
//! `TestEventListener` does (#3978). The registry writes to the standard output,
//! so it runs in a child process whose output the test reads.

use std::{
  cell::RefCell,
  env, error, fmt,
  io::{self, BufRead, BufReader, Write},
  process::{Child, ChildStdin, ChildStdout, Command, Stdio},
  rc::Rc,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::{ActorKilledError, StashError, StashOverflowError},
    logging::{std_out::StdOutLogger, Error, EventSink},
    supervision::{ActorError, FailureCause, NoStackTrace, SupervisorStrategy},
    Actor, ActorContext, Kill, Props,
  },
  message::Message,
  pattern::{
    circuit_breaker::error::{CircuitBreakerError, CircuitBreakerOpenError},
    StatusReply,
  },
  routing::{AskTimeoutError, TimeoutError},
  serialization::{SerializationError, SerializationErrorKind},
};
use fraktor_testkit::event_filter::EventSinkRegistry;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/log_stack_trace_contract.qnt";
const SEED: &str = "0x2743";

/// Set in the child process that [`event_sink_process`] serves.
const SINK_PROCESS: &str = "FRAKTOR_LOG_STACK_TRACE_SINK_PROCESS";
/// The lines around the text that the registry writes for one event.
const BEGIN: &str = "<<<event";
const END: &str = "event>>>";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Origin {
  Initialization,
  Kill,
  UnhandledTerminated,
  Receive,
  Restart,
}

const ORIGINS: [Origin; 5] =
  [Origin::Initialization, Origin::Kill, Origin::UnhandledTerminated, Origin::Receive, Origin::Restart];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Value {
  ActorKilled,
  AskTimeout,
  MyCause,
  Unknown,
  BreakerOpen,
  BreakerTimeout,
  StatusError,
  StashOverflow,
  JavaSerialization,
}

/// What an actor passes on, and Pekko raises as a `NoStackTrace` of its own (#4051).
const PASSED_ON: [Value; 5] =
  [Value::BreakerOpen, Value::BreakerTimeout, Value::StatusError, Value::StashOverflow, Value::JavaSerialization];

const VALUES: [Value; 9] = [
  Value::ActorKilled,
  Value::AskTimeout,
  Value::MyCause,
  Value::Unknown,
  Value::BreakerOpen,
  Value::BreakerTimeout,
  Value::StatusError,
  Value::StashOverflow,
  Value::JavaSerialization,
];

impl Value {
  fn raise(self) -> ActorError {
    match self {
      | Self::ActorKilled => ActorError::from(ActorKilledError::new("raised")),
      | Self::AskTimeout => ActorError::from(AskTimeoutError::new("raised")),
      | Self::MyCause => ActorError::no_stack_trace(MyCause),
      | Self::Unknown => ActorError::custom("raised"),
      | Self::BreakerOpen => Self::refused(CircuitBreakerError::Open(CircuitBreakerOpenError::new(Duration::ZERO))),
      | Self::BreakerTimeout => Self::refused(CircuitBreakerError::Timeout(TimeoutError::new("raised"))),
      | Self::StatusError => Self::passed_on(StatusReply::<Message>::error_message("raised").into_result()),
      | Self::StashOverflow => Self::passed_on::<(), _>(Err(StashError::from(StashOverflowError::new(1)))),
      | Self::JavaSerialization => Self::passed_on::<(), _>(Err(SerializationError::new(
        SerializationErrorKind::JavaSerializationDisabled,
        "raised",
      ))),
    }
  }

  /// The failure of a call through a breaker, as an actor raises it.
  fn refused(error: CircuitBreakerError<ActorError>) -> ActorError {
    error.into_actor_error()
  }

  /// What `?` makes of the error of `result`.
  fn passed_on<T, E: error::Error + Send + Sync + 'static>(result: Result<T, E>) -> ActorError {
    let raise = || -> Result<T, ActorError> { Ok(result?) };
    raise().err().expect("the result is an error")
  }
}

/// `class MyCause(msg: String) extends RuntimeException(msg) with NoStackTrace`
/// (`LoggerSpec.scala:331`).
#[derive(Debug)]
struct MyCause;

impl fmt::Display for MyCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("raised")
  }
}

impl error::Error for MyCause {}

impl NoStackTrace for MyCause {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Printed {
  #[default]
  Nothing,
  ClassAndMessage,
  StackTrace,
  /// The class below the line of the event and no frame, which Pekko never
  /// prints and the model does not know.
  #[serde(skip)]
  ClassBelow,
}

struct Watch(ActorRef);

/// An actor that fails with `value` where `origin` says.
struct Failing {
  origin: Origin,
  value: Value,
}

impl Failing {
  fn fail_in(&self, origin: Origin) -> Result<(), ActorError> {
    if self.origin == origin {
      return Err(self.value.raise());
    }
    Ok(())
  }
}

impl Actor for Failing {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fail_in(Origin::Initialization)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Watch(target)) = message.downcast_ref::<Watch>() {
      context.watch(target)?;
      return Ok(());
    }
    if message.downcast_ref::<&'static str>().is_none() {
      context.unhandled(message);
      return Ok(());
    }
    self.fail_in(Origin::Receive)?;
    Err(ActorError::custom("restart me"))
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.fail_in(Origin::Restart)
  }
}

/// The parent of two [`Failing`] actors, whose decider keeps every cause.
struct Supervisor {
  origin: Origin,
  value: Value,
  children: Arc<Mutex<Vec<ActorRef>>>,
  causes: Arc<Mutex<Vec<FailureCause>>>,
}

impl Actor for Supervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (origin, value) = (self.origin, self.value);
    for name in ["target", "watcher"] {
      let child = context.actor_of(Props::new(move || Failing { origin, value }), name).expect("a child");
      self.children.lock().unwrap().push(child);
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let causes = Arc::clone(&self.causes);
    SupervisorStrategy::one_for_one(1).with_decider(move |child, cause| {
      causes.lock().unwrap().push(cause.clone());
      SupervisorStrategy::default_decider(child, cause)
    })
  }
}

/// Fails an actor at `origin` with `value`, and returns the last cause that its
/// supervisor received.
fn cause_of(origin: Origin, value: Value) -> FailureCause {
  let mut system = ActorSystem::new("LogStackTraceMbt", Arc::new(ChannelBoundary::new()));
  let children: Arc<Mutex<Vec<ActorRef>>> = Arc::default();
  let causes: Arc<Mutex<Vec<FailureCause>>> = Arc::default();
  let (kept_children, kept_causes) = (Arc::clone(&children), Arc::clone(&causes));
  let _supervisor = system.actor_of(Props::new(move || Supervisor {
    origin,
    value,
    children: Arc::clone(&kept_children),
    causes: Arc::clone(&kept_causes),
  }));
  system.run_until_idle();
  let (target, watcher) = {
    let children = children.lock().unwrap();
    (children[0].clone(), children[1].clone())
  };
  match origin {
    | Origin::Initialization => {},
    | Origin::Kill => target.tell(Kill, system.dead_letters()),
    | Origin::UnhandledTerminated => {
      watcher.tell(Watch(target.clone()), system.dead_letters());
      system.run_until_idle();
      target.tell(Kill, system.dead_letters());
    },
    | Origin::Receive | Origin::Restart => target.tell("fail", system.dead_letters()),
  }
  system.run_until_idle();
  let cause = causes.lock().unwrap().last().cloned();
  cause.unwrap_or_else(|| panic!("no cause of {origin:?} with {value:?}"))
}

#[derive(Default)]
struct Capture {
  lines: RefCell<Vec<String>>,
}

impl StdOutLogger for Capture {
  fn println(&self, line: &str) {
    self.lines.borrow_mut().push(line.to_owned());
  }
}

/// The event of a step: one without a cause, or one of the cause that a
/// supervisor received.
fn event_of(failure: Option<(Origin, Value)>) -> Error {
  match failure {
    | Some((origin, value)) => Error::with_failure_cause(&cause_of(origin, value), "source".to_owned(), 0, "message"),
    | None => Error::new("source".to_owned(), 0, "message"),
  }
}

/// Tells which form the cause has in the text `printed` of an event.
fn form_of(printed: &str) -> Printed {
  let (first, below) = printed.split_once('\n').unwrap_or((printed, ""));
  match (first.ends_with(" message"), below.is_empty()) {
    | (true, true) => Printed::Nothing,
    // The frames lead to the event.
    | (true, false) if below.contains("with_failure_cause") => Printed::StackTrace,
    | (true, false) => Printed::ClassBelow,
    | (false, true) => {
      assert!(first.ends_with(')'), "{printed}");
      Printed::ClassAndMessage
    },
    | (false, false) => panic!("neither form of a cause: {printed}"),
  }
}

/// A child process in which an `EventSinkRegistry` publishes the events.
struct SinkProcess {
  child: Child,
  requests: Option<ChildStdin>,
  output: BufReader<ChildStdout>,
}

impl SinkProcess {
  fn start() -> Self {
    let mut child = Command::new(env::current_exe().expect("the path of this test"))
      .args(["--exact", "event_sink_process", "--nocapture"])
      .env(SINK_PROCESS, "1")
      .stdin(Stdio::piped())
      .stdout(Stdio::piped())
      .stderr(Stdio::null())
      .spawn()
      .expect("start the child process");
    let requests = child.stdin.take();
    let output = BufReader::new(child.stdout.take().expect("the output of the child process"));
    Self { child, requests, output }
  }

  /// Returns the text that the registry writes for the event of `failure`.
  fn publish(&mut self, failure: Option<(Origin, Value)>) -> String {
    let requests = self.requests.as_mut().expect("the child process takes requests");
    writeln!(requests, "{failure:?}").expect("ask the child process");
    let mut text: Option<String> = None;
    loop {
      let mut line = String::new();
      let read = self.output.read_line(&mut line).expect("read the output of the child process");
      assert_ne!(read, 0, "the child process ended at {failure:?}");
      match &mut text {
        // The test harness may have written the name of the test before it.
        | None if line.trim_end().ends_with(BEGIN) => text = Some(String::new()),
        | None => {},
        | Some(text) if line.trim_end() == END => return text.clone(),
        | Some(text) => text.push_str(&line),
      }
    }
  }
}

impl Drop for SinkProcess {
  /// Ends the requests, at which the child process ends.
  fn drop(&mut self) {
    drop(self.requests.take());
    drop(self.child.wait());
  }
}

/// The child process of [`SinkProcess`]. Does nothing in the test run itself.
#[test]
fn event_sink_process() {
  if env::var_os(SINK_PROCESS).is_none() {
    return;
  }
  let failures: Vec<_> = ORIGINS
    .into_iter()
    .flat_map(|origin| VALUES.map(|value| Some((origin, value))))
    .chain([None])
    .map(|failure| (format!("{failure:?}"), failure))
    .collect();
  let registry = EventSinkRegistry::new();
  for request in io::stdin().lines() {
    let request = request.expect("a request");
    let (_, failure) = failures.iter().find(|(name, _)| *name == request).expect("a known failure");
    let event = event_of(*failure);
    writeln!(io::stdout(), "{BEGIN}").expect("start the text");
    registry.publish(&event);
    writeln!(io::stdout(), "{END}").expect("end the text");
  }
}

/// What prints the events of a replay.
enum Printer {
  StdOutLogger,
  /// The registry, with its text changed as a negative control wants it.
  EventSink(SinkProcess, fn(String) -> String),
}

impl Printer {
  fn print(&mut self, failure: Option<(Origin, Value)>) -> Printed {
    form_of(&match self {
      | Self::StdOutLogger => {
        let logger = Capture::default();
        logger.print(&event_of(failure));
        logger.lines.into_inner().concat()
      },
      | Self::EventSink(process, change) => {
        let text = process.publish(failure);
        change(text.strip_suffix('\n').expect("the registry ends the line").to_owned())
      },
    })
  }
}

/// Every step whose printed form is not the one of the model: its index, its
/// action, the form of the model, and the printed one.
type Differences = Vec<(usize, String, Printed, Printed)>;

#[derive(Debug, Default)]
struct Trail {
  step: usize,
  action: String,
  steps_replayed: usize,
  /// What each step raised, and where.
  raised: Vec<(Origin, Value)>,
  differences: Differences,
}

/// The part of the model's `state` that the driver observes.
#[derive(Debug, Default, Deserialize)]
struct Shown {
  printed: Printed,
}

#[derive(Debug, Default, Deserialize)]
struct Observed {
  state: Shown,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl PartialEq for Observed {
  /// Writes a difference into the trail, so that a test can name it.
  fn eq(&self, other: &Self) -> bool {
    let (model, actual, trail) = match (&self.trail, &other.trail) {
      | (Some(trail), None) => (other, self, trail),
      | (None, Some(trail)) => (self, other, trail),
      | _ => return self.state.printed == other.state.printed,
    };
    let mut trail = trail.borrow_mut();
    let found = (trail.step, trail.action.clone(), model.state.printed, actual.state.printed);
    if model.state.printed != actual.state.printed && trail.differences.last() != Some(&found) {
      trail.differences.push(found);
    }
    true
  }
}

struct ReplayDriver {
  printer: Printer,
  printed: Printed,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver {
  fn new(printer: Printer) -> Self {
    Self { printer, printed: Printed::default(), trail: Rc::default() }
  }

  fn log(&mut self, origin: Origin, value: Value) {
    self.trail.borrow_mut().raised.push((origin, value));
    self.printed = self.printer.print(Some((origin, value)));
  }
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let picked = step.nondet_pick(name).unwrap_or_else(|| panic!("no pick `{name}`"));
  Ok(T::deserialize(picked.clone())?)
}

impl ItfReplayDriver for ReplayDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    {
      let mut trail = self.trail.borrow_mut();
      trail.step = if action == "init" { 0 } else { trail.step + 1 };
      trail.steps_replayed += trail.step.min(1);
      trail.action = action.to_owned();
    }
    match action {
      | "init" => self.printed = self.printer.print(None),
      | "mutantValueBeforeWrapper" => self.log(Origin::Initialization, Value::AskTimeout),
      | "mutantOnlyPekkosOwn" => self.log(Origin::Receive, Value::MyCause),
      | "mutantPassedOnWithStackTrace" => self.log(Origin::Receive, Value::StashOverflow),
      | "log" | "step" => self.log(pick(step, "origin")?, pick(step, "value")?),
      | other => panic!("unexpected Quint action: {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<ReplayDriver> for Observed {
  fn from_driver(driver: &ReplayDriver) -> QuintResult<Self> {
    Ok(Self { state: Shown { printed: driver.printed }, trail: Some(Rc::clone(&driver.trail)) })
  }
}

fn replay(printer: Printer, step: &str, max_samples: usize, max_steps: usize, mode: ReplayMode) -> Trail {
  let driver = ReplayDriver::new(printer);
  let trail = Rc::clone(&driver.trail);
  let config = Config {
    test_name: format!("log_stack_trace {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("log_stack_trace_contract")),
      init: Some(String::from("init")),
      step: Some(String::from(step)),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: String::from(SEED),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(printer: Printer, mode: ReplayMode) {
  let trail = replay(printer, "step", 10, 30, mode);
  assert!(trail.steps_replayed >= 30, "the walks replay steps: {}", trail.steps_replayed);
  for origin in [Origin::Receive, Origin::Initialization, Origin::Restart] {
    assert!(
      trail.raised.contains(&(origin, Value::MyCause)),
      "the walks raise a `NoStackTrace` of their own: {origin:?}"
    );
  }
  for value in PASSED_ON {
    assert!(trail.raised.contains(&(Origin::Receive, value)), "the walks pass on {value:?}");
  }
  assert_eq!(trail.differences, Differences::new());
}

fn assert_rejects(mutant: &str, modelled: Printed, printed: Printed, mode: ReplayMode) {
  let trail = replay(Printer::StdOutLogger, mutant, 1, 1, mode);
  assert_eq!(trail.differences, [(1, String::from(mutant), modelled, printed)], "the model is not Pekko's");
}

// Negative control: a wrapper that is told by the value it was raised around.
fn assert_rejects_a_wrapper_told_by_its_value(mode: ReplayMode) {
  assert_rejects("mutantValueBeforeWrapper", Printed::ClassAndMessage, Printed::StackTrace, mode);
}

// Negative control: a rule that knows only the `NoStackTrace` exceptions of Pekko itself (#3979).
fn assert_rejects_a_rule_of_pekkos_own_exceptions(mode: ReplayMode) {
  assert_rejects("mutantOnlyPekkosOwn", Printed::StackTrace, Printed::ClassAndMessage, mode);
}

// Negative control: a rule that forgets the exceptions of Pekko that an actor passes on (#4051).
fn assert_rejects_a_rule_without_what_is_passed_on(mode: ReplayMode) {
  assert_rejects("mutantPassedOnWithStackTrace", Printed::StackTrace, Printed::ClassAndMessage, mode);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn log_stack_trace_matches_quint() {
  assert_matches_the_model(Printer::StdOutLogger, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn log_stack_trace_rejects_a_wrapper_told_by_its_value() {
  assert_rejects_a_wrapper_told_by_its_value(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn log_stack_trace_rejects_a_rule_of_pekkos_own_exceptions() {
  assert_rejects_a_rule_of_pekkos_own_exceptions(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn log_stack_trace_rejects_a_rule_without_what_is_passed_on() {
  assert_rejects_a_rule_without_what_is_passed_on(mode_of_the_run());
}

#[test]
fn log_stack_trace_matches_cached_walks() {
  assert_matches_the_model(Printer::StdOutLogger, ReplayMode::Cache);
}

#[test]
fn log_stack_trace_rejects_each_cached_mutant() {
  assert_rejects_a_wrapper_told_by_its_value(ReplayMode::Cache);
  assert_rejects_a_rule_of_pekkos_own_exceptions(ReplayMode::Cache);
  assert_rejects_a_rule_without_what_is_passed_on(ReplayMode::Cache);
}

// `TestEventListener` prints an event that no filter matches through
// `StdOutLogger` (TestEventListener.scala:557,569).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_sink_registry_log_stack_trace_matches_quint() {
  assert_matches_the_model(Printer::EventSink(SinkProcess::start(), |text| text), mode_of_the_run());
}

#[test]
fn event_sink_registry_log_stack_trace_matches_cached_walks() {
  assert_matches_the_model(Printer::EventSink(SinkProcess::start(), |text| text), ReplayMode::Cache);
}

// Negative control: the registry with a `NoStackTrace` on a line of its own, and
// the registry without the frames, as it printed both before #3978.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_sink_registry_log_stack_trace_rejects_the_class_below_the_event() {
  let on_a_new_line: fn(String) -> String = |text| text.replacen(" message (", " message\n(", 1);
  let without_frames: fn(String) -> String = |text| text.lines().take(2).collect::<Vec<_>>().join("\n");
  for (change, model) in [(on_a_new_line, Printed::ClassAndMessage), (without_frames, Printed::StackTrace)] {
    let trail = replay(Printer::EventSink(SinkProcess::start(), change), "step", 10, 30, mode_of_the_run());
    let mut found: Vec<_> =
      trail.differences.into_iter().map(|(_, action, model, printed)| (action, model, printed)).collect();
    found.dedup();
    assert_eq!(found, [(String::from("step"), model, Printed::ClassBelow)], "only this form of a cause differs");
  }
}
