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
//! `crates/actor/kernel/specs/interface/log_stack_trace_contract.qnt` (#2743).
//!
//! Each step fails a real actor, takes the cause that its supervisor's decider
//! received, and prints an `Error` event of it with `StdOutLogger`.

use std::{
  cell::RefCell,
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::ActorKilledError,
    logging::{std_out::StdOutLogger, Error},
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Kill, Props,
  },
  message::Message,
  routing::AskTimeoutException,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/log_stack_trace_contract.qnt";
const SEED: &str = "0x2743";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Origin {
  Initialization,
  Kill,
  UnhandledTerminated,
  Receive,
  Restart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Value {
  ActorKilled,
  AskTimeout,
  Unknown,
}

impl Value {
  fn raise(self) -> ActorError {
    match self {
      | Self::ActorKilled => ActorError::from(ActorKilledError::new("raised")),
      | Self::AskTimeout => ActorError::from(AskTimeoutException::new("raised")),
      | Self::Unknown => ActorError::custom("raised"),
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Printed {
  #[default]
  Nothing,
  ClassAndMessage,
  StackTrace,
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

/// Prints `event` and tells which form its cause has.
fn print(event: &Error) -> Printed {
  let logger = Capture::default();
  logger.print(event);
  let printed = logger.lines.borrow().concat();
  let (first, frames) = printed.split_once('\n').unwrap_or((printed.as_str(), ""));
  match (first.ends_with(" message"), frames.is_empty()) {
    | (true, true) => Printed::Nothing,
    | (true, false) => {
      assert!(frames.contains("with_failure_cause"), "the frames lead to the event: {printed}");
      Printed::StackTrace
    },
    | (false, true) => {
      assert!(first.ends_with(')'), "{printed}");
      Printed::ClassAndMessage
    },
    | (false, false) => panic!("neither form of a cause: {printed}"),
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

#[derive(Default)]
struct ReplayDriver {
  printed: Printed,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver {
  fn log(&mut self, origin: Origin, value: Value) {
    let cause = cause_of(origin, value);
    self.printed = print(&Error::with_failure_cause(&cause, "source".to_owned(), 0, "message"));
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
      | "init" => self.printed = print(&Error::new("source".to_owned(), 0, "message")),
      | "mutantValueBeforeWrapper" => self.log(Origin::Initialization, Value::AskTimeout),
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

fn replay(step: &str, max_samples: usize, max_steps: usize) -> Trail {
  let driver = ReplayDriver::default();
  let trail = Rc::clone(&driver.trail);
  let config = TestRunner {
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
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn log_stack_trace_matches_quint() {
  let trail = replay("step", 5, 30);
  assert!(trail.steps_replayed >= 30, "the walks replay steps: {}", trail.steps_replayed);
  assert_eq!(trail.differences, Differences::new());
}

// Negative control: a wrapper that is told by the value it was raised around.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn log_stack_trace_rejects_a_wrapper_told_by_its_value() {
  let trail = replay("mutantValueBeforeWrapper", 1, 1);
  let expected = (1, String::from("mutantValueBeforeWrapper"), Printed::ClassAndMessage, Printed::StackTrace);
  assert_eq!(trail.differences, [expected], "the model leaves out the trace that Pekko prints");
}
