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

//! Replays the walks of `specs/boundary/logger_queue_cleanup_boundary.qnt` on real
//! actor systems via `quint-connect` (#2871).
//!
//! Each walk has a system of its own that only the driver runs, and in it an
//! actor with the logger mailbox. The messages of the walk wait in that mailbox
//! until the walk stops the actor. After each step the driver compares the
//! numbers of the events that the system's sink got and of those that came on
//! the standard output, and how many messages went to dead letters.

use alloc::{format, string::String, vec::Vec};
use core::any::Any;
use std::{io, sync::Mutex};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    logging::{Debug, Error, EventSink, Info, LogEvent, LogLevel, Warning},
    supervision::SupervisorStrategy,
    Props,
  },
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{
    assert_all_rejected, capture_standard_out, pick_bool, pick_enum, rejected_as_named, resolve_seed, ChannelBoundary,
  },
};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/logger_queue_cleanup_boundary.qnt";
const SEED: &str = "0x2871";
const SAMPLES: usize = 100;
const STEPS: usize = 7;
/// Stands before the number of a message in its text.
const LABEL: &str = "left-in-the-queue-";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Life {
  NotStarted,
  Queueing,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Setting {
  #[serde(rename = "AtOff")]
  Off,
  #[serde(rename = "AtError")]
  Error,
  #[serde(rename = "AtWarning")]
  Warning,
  #[serde(rename = "AtInfo")]
  Info,
  #[serde(rename = "AtDebug")]
  Debug,
}

impl Setting {
  fn level(self) -> LogLevel {
    match self {
      | Self::Off => LogLevel::Off,
      | Self::Error => LogLevel::Error,
      | Self::Warning => LogLevel::Warning,
      | Self::Info => LogLevel::Info,
      | Self::Debug => LogLevel::Debug,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Body {
  #[serde(rename = "ErrorEvent")]
  Error,
  #[serde(rename = "WarningEvent")]
  Warning,
  #[serde(rename = "InfoEvent")]
  Info,
  #[serde(rename = "DebugEvent")]
  Debug,
  #[serde(rename = "NoEvent")]
  Other,
}

impl Body {
  fn message(self, number: usize) -> Message {
    let (source, text) = (String::from("logger-queue-cleanup"), format!("{LABEL}{number}"));
    match self {
      | Self::Error => Message::new(Error::new(source, 0, text.as_str())),
      | Self::Warning => Message::new(Warning::new(source, 0, text.as_str())),
      | Self::Info => Message::new(Info::new(source, 0, text.as_str())),
      | Self::Debug => Message::new(Debug::new(source, 0, text.as_str())),
      | Self::Other => Message::new(text),
    }
  }
}

/// The number of the message that `text` ends with, if it is one of the walk's.
fn number_in(text: &str) -> Option<usize> {
  text.trim_end().rsplit_once(LABEL)?.1.parse().ok()
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Seen {
  state: Written,
}

/// Where the messages went: the model's record without its input and its
/// contract.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Written {
  life: Life,
  to_sink: Vec<usize>,
  to_stdout: Vec<usize>,
  dead_letters: usize,
}

type Numbers = Arc<Mutex<Vec<usize>>>;

fn read(numbers: &Numbers) -> Vec<usize> {
  numbers.lock().expect("no thread panics with the numbers").clone()
}

struct Sink(Numbers);

impl EventSink for Sink {
  fn publish(&self, event: &dyn LogEvent) {
    let number = event.message().and_then(number_in);
    self.0.lock().expect("no thread panics with the numbers").extend(number);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// The system of one walk, and its logger.
struct Running {
  system: ActorSystem,
  logger: ActorRef,
}

impl Running {
  fn start(setting: Setting, to_sink: Option<&Numbers>, dead_letters: &Numbers) -> Self {
    let mut system = ActorSystem::new("LoggerQueueCleanup", Arc::new(ChannelBoundary::new()));
    if let Some(numbers) = to_sink {
      system.set_event_sink(Arc::new(Sink(Arc::clone(numbers))));
    }
    system.event_stream().set_log_level(setting.level());
    let dead = Arc::clone(dead_letters);
    let listener = system.function_ref("dead-letters", move |_, message: Message| {
      if message.is::<DeadLetter>() {
        dead.lock().expect("no thread panics with the numbers").push(0);
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
    // The stop of an inner actor overtakes the messages in its mailbox.
    let parent = system.actor_of(Props::empty());
    let logger = system
      .downgrade()
      .try_spawn_child(
        &parent,
        Props::empty().with_mailbox("pekko.actor.mailbox.logger-queue"),
        Some("logger"),
        SupervisorStrategy::default_strategy(),
      )
      .expect("the logger starts");
    system.run_until_idle();
    Self { system, logger }
  }
}

struct CleanupDriver {
  running: Option<Running>,
  life: Life,
  left: usize,
  to_sink: Numbers,
  to_stdout: Vec<usize>,
  dead_letters: Numbers,
}

impl Default for CleanupDriver {
  fn default() -> Self {
    Self {
      running: None,
      life: Life::NotStarted,
      left: 0,
      to_sink: Numbers::default(),
      to_stdout: Vec::new(),
      dead_letters: Numbers::default(),
    }
  }
}

impl CleanupDriver {
  fn running(&mut self) -> Result<&mut Running> {
    Ok(self.running.as_mut().ok_or_else(|| io::Error::other("no logger runs"))?)
  }

  fn leave(&mut self, body: Body) -> Result {
    let message = body.message(self.left);
    self.left += 1;
    let Running { system, logger } = self.running()?;
    logger.tell(message, system.dead_letters());
    Ok(())
  }

  fn clean_up(&mut self) -> Result {
    let Running { system, logger } = self.running()?;
    let lines = capture_standard_out(|| {
      system.stop(logger);
      system.run_until_idle();
    });
    self.to_stdout.extend(lines.iter().filter_map(|line| number_in(line)));
    self.life = Life::Stopped;
    Ok(())
  }
}

impl Drop for CleanupDriver {
  fn drop(&mut self) {
    if let Some(Running { mut system, .. }) = self.running.take() {
      drop(system.terminate());
      system.run_until_idle();
    }
  }
}

impl State<CleanupDriver> for Seen {
  fn from_driver(driver: &CleanupDriver) -> Result<Self> {
    Ok(Self {
      state: Written {
        life: driver.life,
        to_sink: read(&driver.to_sink),
        to_stdout: driver.to_stdout.clone(),
        dead_letters: read(&driver.dead_letters).len(),
      },
    })
  }
}

impl ReplayDriver for CleanupDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "noLogger" => *self = Self::default(),
      | "start" => {
        let sink = pick_bool(step, "hasSink")?.then_some(&self.to_sink);
        self.running = Some(Running::start(pick_enum(step, "setting")?, sink, &self.dead_letters));
        self.life = Life::Queueing;
      },
      | "leave" => self.leave(pick_enum(step, "body")?)?,
      | "rest" => {},
      // A mutant names another end of the same stop.
      | "cleanUp"
      | "mutantCleanUpIgnoresOff"
      | "mutantCleanUpPrintsBesideTheSink"
      | "mutantCleanUpNeedsASink"
      | "mutantCleanUpWritesDeadLetters" => self.clean_up()?,
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CleanupDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay<D>(mode: ReplayMode, step: &str, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: step.into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: Some("noLogger".into()),
      step: Some(step.into()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: resolve_seed(SEED),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  replay(mode, "step", CleanupDriver::default()).unwrap_or_else(|error| panic!("{error:#}"));
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

/// Whether the model's end of a walk, the first argument, and the system's
/// part in the way that a mutant names.
type Differs = fn(&Seen, &Seen) -> bool;

// Negative controls: each mutant cleans up in one wrong way, and the real system
// leaves its walks at that very step, in the place where the messages went.
fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &str, Differs); 4] = [
    ("mutantStepCleanUpIgnoresOff", "mutantCleanUpIgnoresOff", |Seen { state: model }, Seen { state: real }| {
      !(model.to_sink.is_empty() && model.to_stdout.is_empty()) && real.to_sink.is_empty() && real.to_stdout.is_empty()
    }),
    (
      "mutantStepCleanUpPrintsBesideTheSink",
      "mutantCleanUpPrintsBesideTheSink",
      |Seen { state: model }, Seen { state: real }| {
        model.to_sink.is_empty() && real.to_stdout.is_empty() && model.to_stdout == real.to_sink
      },
    ),
    ("mutantStepCleanUpNeedsASink", "mutantCleanUpNeedsASink", |Seen { state: model }, Seen { state: real }| {
      model.to_stdout.is_empty() && !real.to_stdout.is_empty()
    }),
    (
      "mutantStepCleanUpWritesDeadLetters",
      "mutantCleanUpWritesDeadLetters",
      |Seen { state: model }, Seen { state: real }| model.dead_letters > 0 && real.dead_letters == 0,
    ),
  ];
  assert_all_rejected(mutants.into_iter().map(|(walks, action, differs)| {
    rejected_as_named(walks, CleanupDriver::default(), Some(action), differs, |driver| replay(mode, walks, driver))
  }));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logger_queue_cleanup_mbt() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logger_queue_cleanup_mbt_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}

#[test]
fn logger_queue_cleanup_matches_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn logger_queue_cleanup_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}
