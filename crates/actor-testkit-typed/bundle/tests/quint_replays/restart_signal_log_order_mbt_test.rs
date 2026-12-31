// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays crates/actor-typed/kernel/specs/interface/restart_signal_log_order_contract.qnt on the
//! system of a real `ActorTestKit` (#3961): the events of a supervised behavior, of its supervisor
//! and of the logger must come in the order of the model, one at each step.

use std::{
  io,
  panic::panic_any,
  sync::{mpsc, Arc},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{
      filter::{LoggingFilter, LoggingFilterSetup},
      ActorLogClass, Error, LogEvent, Warning,
    },
    setup::ActorSystemSetup,
    supervision::ActorError,
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  logging::LogLevel,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestError};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/restart_signal_log_order_contract.qnt";
const SAMPLES: usize = 40;
const STEPS: usize = 12;
/// The limit of both strategies that restart, as in the model.
const MAX_RESTARTS: u32 = 1;
const NO_COUNT: i64 = -1;
const SHORT: Duration = Duration::from_millis(1);
/// Longer than a walk, so that no count of restarts is reset.
const LONG: Duration = Duration::from_secs(3600);

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Restarts,
  BacksOff,
  Resumes,
  Stops,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Input {
  AtMessage,
  AtSignal,
}

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Conduct {
  Returns,
  Panics,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Logger {
  Writes,
  Breaks,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Event {
  Started,
  Worked,
  Failed,
  PreRestarted,
  PreRestartFailureLogged,
  FailureLogged,
  LoggerBroke,
  PostStopped,
}

/// What a user sees since the last start, message or failure of the actor.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  events: Vec<Event>,
  error_count: i64,
}

impl Default for Observed {
  fn default() -> Self {
    Self { events: Vec::new(), error_count: NO_COUNT }
  }
}

/// The one line that the behavior, its supervisor and the logger write to, all on the thread that
/// runs the actor. An entry has the count that a log of the supervisor shows.
#[derive(Clone)]
struct Line(mpsc::Sender<(Event, i64)>);

impl Line {
  fn put(&self, event: Event) {
    self.put_counted(event, NO_COUNT);
  }

  fn put_counted(&self, event: Event, count: i64) {
    // Nobody listens any more once a walk has ended.
    self.0.send((event, count)).unwrap_or_default();
  }
}

enum Command {
  Work,
  Fail(Input),
}

fn boom() -> ActorError {
  ActorError::from(TestError::new("boom"))
}

fn behavior(line: Line, conduct: Conduct) -> Behavior<Command> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
    line.put(Event::Started);
    // The behavior hears of the panic of an adapter as a signal.
    let adapter = ctx.message_adapter(|_: u8| -> Command { panic_any(TestError::new("no message")) });
    let (line, own) = (line.clone(), line.clone());
    Behaviors::try_receive_with_signal(
      move |_ctx, command| match command {
        | Command::Work => {
          own.put(Event::Worked);
          Ok(Behaviors::same())
        },
        | Command::Fail(Input::AtMessage) => {
          own.put(Event::Failed);
          Err(boom())
        },
        | Command::Fail(Input::AtSignal) => {
          adapter.tell(0);
          Ok(Behaviors::same())
        },
      },
      move |_ctx, signal| match signal {
        | Signal::MessageAdaptionFailure(_) => {
          line.put(Event::Failed);
          Err(boom())
        },
        | Signal::PreRestart => {
          line.put(Event::PreRestarted);
          if conduct == Conduct::Panics {
            panic_any(TestError::new("no cleanup"));
          }
          Ok(Behaviors::same())
        },
        | Signal::PostStop => {
          line.put(Event::PostStopped);
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::unhandled()),
      },
    )
  })
}

/// Panics at a warning, the level at which the supervisors log here.
struct BrittleFilter(Line);

impl LoggingFilter for BrittleFilter {
  fn is_error_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    self.0.put(Event::LoggerBroke);
    panic_any(TestError::new("no log"))
  }

  fn is_info_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    false
  }

  fn is_debug_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    false
  }
}

/// The count in `Supervisor <name> saw failure [<count>]: <text>`, or [`NO_COUNT`].
fn count_in(text: &str) -> i64 {
  let shown = text.split_once("saw failure [").and_then(|(_, rest)| rest.split_once(']'));
  shown.map_or(NO_COUNT, |(count, _)| count.parse().expect("a count is a number"))
}

/// One actor of a system of its own.
struct Scene {
  kit: ActorTestKit,
  events: mpsc::Receiver<(Event, i64)>,
  actor: ActorRef<Command>,
}

impl Scene {
  fn start(strategy: Strategy, conduct: Conduct, logger: Logger) -> Self {
    let (sender, events) = mpsc::channel();
    let line = Line(sender);
    let setup = match logger {
      | Logger::Writes => ActorSystemSetup::empty(),
      | Logger::Breaks => {
        let line = line.clone();
        ActorSystemSetup::empty()
          .with_setup(LoggingFilterSetup::new(move |_stream| Arc::new(BrittleFilter(line.clone()))))
      },
    };
    let kit = ActorTestKit::with_setup("RestartSignalLogOrderMbt", setup);
    let classic = kit.system().classic();
    let seen = line.clone();
    let listener = classic.downgrade().function_ref("log", move |_, message| {
      if message.downcast_ref::<Error>().is_some_and(|error| error.message() == Some("failure during PreRestart")) {
        seen.put(Event::PreRestartFailureLogged);
      }
      let warning = message.downcast_ref::<Warning>().and_then(LogEvent::message);
      if let Some(text) = warning.filter(|text| text.contains("saw failure") && text.ends_with(": boom")) {
        seen.put_counted(Event::FailureLogged, count_in(text));
      }
    });
    for class in [EventClass::of::<Error>(), EventClass::of::<Warning>()] {
      assert!(classic.event_stream().subscribe(Some(listener.clone()), class));
    }
    let strategy: SupervisorStrategy = match strategy {
      | Strategy::Restarts => SupervisorStrategy::restart().with_limit(MAX_RESTARTS, LONG).into(),
      | Strategy::BacksOff => SupervisorStrategy::restart_with_backoff(SHORT, SHORT, 0.0)
        .with_max_restarts(MAX_RESTARTS)
        .with_reset_backoff_after(LONG)
        .into(),
      | Strategy::Resumes => SupervisorStrategy::resume(),
      | Strategy::Stops => SupervisorStrategy::stop(),
    };
    let actor = kit.spawn(behavior(line, conduct).on_failure_any(strategy.with_log_level(LogLevel::Warn)));
    Self { kit, events, actor }
  }

  /// The next event. The kit runs its actors on the thread that waits for them.
  fn next(&self) -> Result<(Event, i64)> {
    let system = self.kit.system().classic().downgrade();
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(10));
    while Instant::now() < deadline {
      system.run_until_idle();
      if let Ok(event) = self.events.recv_timeout(SHORT) {
        return Ok(event);
      }
    }
    Err(io::Error::other("the actor does nothing more").into())
  }
}

#[derive(Default)]
struct RestartOrder {
  scene: Option<Scene>,
  observed: Observed,
}

impl RestartOrder {
  fn scene(&self) -> Result<&Scene> {
    Ok(self.scene.as_ref().ok_or_else(|| io::Error::other("the model starts the actor first"))?)
  }

  /// Sends `command`, whose events follow.
  fn tell(&mut self, command: Command) -> Result {
    self.observed = Observed::default();
    self.scene()?.actor.tell(command);
    self.see_next()
  }

  fn see_next(&mut self) -> Result {
    let (event, count) = self.scene()?.next()?;
    self.see(event, count);
    Ok(())
  }

  fn see(&mut self, event: Event, count: i64) {
    self.observed.events.push(event);
    if event == Event::FailureLogged {
      self.observed.error_count = count;
    }
  }

  /// Notes what comes after the actor has stopped.
  fn see_the_rest(&mut self) -> Result {
    let scene = self.scene()?;
    scene.kit.stop(&scene.actor);
    let rest: Vec<_> = scene.events.try_iter().collect();
    for (event, count) in rest {
      self.see(event, count);
    }
    Ok(())
  }
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for RestartOrder {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        *self = Self::default();
        Ok(())
      },
      | "start" => {
        self.scene = Some(Scene::start(pick(step, "strategy")?, pick(step, "conduct")?, pick(step, "logger")?));
        self.see_next()
      },
      | "work" => self.tell(Command::Work),
      | "failInput" => self.tell(Command::Fail(pick(step, "input")?)),
      | "signalPreRestart"
      | "logPreRestartFailure"
      | "logFailure"
      | "restart"
      | "postStop"
      | "mutantLogsFirst"
      | "mutantLoggerCostsPreRestart"
      | "mutantPreRestartFailureIsSilent"
      | "mutantSignalsWithoutRestart"
      | "mutantSignalsAtTheLimit" => self.see_next(),
      | "rest" => self.see_the_rest(),
      | other => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RestartOrder {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<RestartOrder> for Observed {
  fn from_driver(driver: &RestartOrder) -> Result<Self> {
    Ok(driver.observed.clone())
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(mode: ReplayMode, step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(RestartOrder::default());
  let config = Config {
    test_name: format!("restart_signal_log_order {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay(mode, "step");
  assert!(walks.divergences.is_empty(), "the supervisor differs from the model after {:?}", walks.divergences);
  let actions = [
    "init",
    "start",
    "work",
    "failInput",
    "signalPreRestart",
    "logPreRestartFailure",
    "logFailure",
    "restart",
    "postStop",
    "rest",
  ];
  assert_eq!(walks.actions, actions.map(str::to_owned).into(), "the walks take every action");
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for mutant in
    ["LogsFirst", "LoggerCostsPreRestart", "PreRestartFailureIsSilent", "SignalsWithoutRestart", "SignalsAtTheLimit"]
  {
    let walks = replay(mode, &format!("mutantStep{mutant}"));
    let divergence = (format!("mutant{mutant}"), vec!["events".to_owned()]);
    assert_eq!(walks.divergences, [divergence].into(), "only the mutant {mutant} differs, in `events`");
  }
}

#[test]
fn restart_signal_log_order_contract_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn restart_signal_log_order_contract_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_signal_log_order_contract_matches_quint_spec() {
  assert_matches_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_signal_log_order_contract_rejects_each_mutant() {
  assert_rejects_each_mutant(from_env());
}
