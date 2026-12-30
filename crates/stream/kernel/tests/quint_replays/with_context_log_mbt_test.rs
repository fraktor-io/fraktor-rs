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

//! Replays `specs/interface/with_context_log_contract.qnt` on the `log` operators of
//! `FlowWithContext`, in a running stream whose sender and receiver do only what the spec says.

use std::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LogPublisher};
use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::{Attributes, LogLevelsAttribute},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  log_records::{LogRecords, Record},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
  supervised_bench::{Pair, Receiver, Seen, Sender, SupervisedBench},
};

const SPEC: &str = "specs/interface/with_context_log_contract.qnt";

const BAD: u32 = 9;
const FACTOR: u32 = 100;

/// The source of the events of the logger that the user passes.
const USER: &str = "loggerOfTheUser";
/// How the source of the logger of the materializer starts.
const MATERIALIZER: &str = "org.apache.pekko.stream.Log(";
/// The name of the operator, which stands in front of every message.
const NAME: &str = "[numbers] ";

const RUNS: &[(&str, usize)] = &[
  ("everyElementIsLoggedTest", 7),
  ("extractedValueIsLoggedTest", 4),
  ("elementLoggingCanBeOffTest", 5),
  ("attributesAndLoggerOfTheUserTest", 4),
  ("stopFailsTheStreamTest", 3),
  ("resumeSkipsTheFailedElementTest", 4),
  ("restartSkipsTheFailedElementTest", 4),
];

/// The runs whose `extract` may fail with an `Err`: those with the logger of the materializer.
const RUNS_WITH_ERRORS: &[(&str, usize)] = &[
  ("extractedValueIsLoggedTest", 4),
  ("elementLoggingCanBeOffTest", 5),
  ("stopFailsTheStreamTest", 3),
  ("restartSkipsTheFailedElementTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugLogsTheContext",
    run: "everyElementIsLoggedTest",
    edits: &[(
      "Element(extracted(s.settings.extraction, element))), element)",
      "Element(extracted(s.settings.extraction, s.given.length()))), element)",
    )],
    violates: ("elementsAreLoggedWithoutContext", "senderGives"),
    diverges: r#"everyElementIsLoggedTest step 2 SenderGives.records: expected [{"event":{"tag":"Element","value":1},"level":{"tag":"Debug"},"logger":{"tag":"OfTheMaterializer"}}], got [{"event":{"tag":"Element","value":2},"level":{"tag":"Debug"},"logger":{"tag":"OfTheMaterializer"}}]"#,
  },
  Mutant {
    name: "BugOffStillExtracts",
    run: "elementLoggingCanBeOffTest",
    edits: &[
      (
        "    if (extractFails(s.settings, element)) failed(s)",
        "    if (s.settings.extraction == Extracted and element == BAD) failed(s)",
      ),
      (".then(senderGives(BAD)).then(receiverAsks).then(senderCompletes)", ".then(senderGives(BAD))"),
    ],
    violates: ("pairsPassUnchanged", "senderGives"),
    diverges: r#"elementLoggingCanBeOffTest step 2 SenderGives.got: expected [], got [{"context":1,"element":9}]"#,
  },
  Mutant {
    name: "BugIgnoresTheLevels",
    run: "attributesAndLoggerOfTheUserTest",
    edits: &[("recorded(s, elementLevel(s.settings.levels), Element", "recorded(s, elementLevel(Default), Element")],
    violates: ("recordsFollowTheSettings", "senderGives"),
    diverges: r#"attributesAndLoggerOfTheUserTest step 2 SenderGives.records: expected [{"event":{"tag":"Element","value":1},"level":{"tag":"Debug"},"logger":{"tag":"OfTheUser"}}], got [{"event":{"tag":"Element","value":1},"level":{"tag":"Info"},"logger":{"tag":"OfTheUser"}}]"#,
  },
  Mutant {
    name: "BugIgnoresTheLoggerOfTheUser",
    run: "attributesAndLoggerOfTheUserTest",
    edits: &[("logger: s.settings.logger, event: event", "logger: OfTheMaterializer, event: event")],
    violates: ("recordsFollowTheSettings", "senderCompletes"),
    diverges: r#"attributesAndLoggerOfTheUserTest step 2 SenderGives.records: expected [{"event":{"tag":"Element","value":1},"level":{"tag":"Info"},"logger":{"tag":"OfTheMaterializer"}}], got [{"event":{"tag":"Element","value":1},"level":{"tag":"Info"},"logger":{"tag":"OfTheUser"}}]"#,
  },
  Mutant {
    name: "BugCompletionIsNotLogged",
    run: "everyElementIsLoggedTest",
    edits: &[(
      "ended(recorded(s, finishLevel(s.settings.levels), UpstreamFinished), GotCompletion)",
      "ended(s, GotCompletion)",
    )],
    violates: ("completionIsLoggedLast", "senderCompletes"),
    diverges: r#"everyElementIsLoggedTest step 5 SenderCompletes.records: expected [{"event":{"tag":"Element","value":2},"level":{"tag":"Debug"},"logger":{"tag":"OfTheMaterializer"}},{"event":{"tag":"Element","value":1},"level":{"tag":"Debug"},"logger":{"tag":"OfTheMaterializer"}}], got [{"event":{"tag":"Element","value":2},"level":{"tag":"Debug"},"logger":{"tag":"OfTheMaterializer"}},{"event":{"tag":"Element","value":1},"level":{"tag":"Debug"},"logger":{"tag":"OfTheMaterializer"}},{"event":{"tag":"UpstreamFinished"},"level":{"tag":"Debug"},"logger":{"tag":"OfTheMaterializer"}}]"#,
  },
  Mutant {
    name: "BugLosesTheContext",
    run: "everyElementIsLoggedTest",
    edits: &[("{ element: element, context: s.given.length() }", "{ element: element, context: 0 }")],
    violates: ("pairsPassUnchanged", "senderGives"),
    diverges: r#"everyElementIsLoggedTest step 2 SenderGives.got: expected [{"context":0,"element":2}], got [{"context":1,"element":2}]"#,
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "stopFailsTheStreamTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "stopFailsTheStreamTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "resumeSkipsTheFailedElementTest",
    edits: &[
      ("| Resume => { ...s, asked: true }", "| Resume => ended(s, GotCallbackFailure)"),
      ("\n      .then(senderGives(2)).expect(state.got == [{ element: 2, context: 2 }] and invariant)", ""),
    ],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "resumeSkipsTheFailedElementTest step 2 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugRestartFailsTheStream",
    run: "restartSkipsTheFailedElementTest",
    edits: &[
      ("| Restart => { ...s, asked: true }", "| Restart => ended(s, GotCallbackFailure)"),
      ("\n      .then(senderGives(1)).expect(state.records[0].event == Element(100) and invariant)", ""),
    ],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "restartSkipsTheFailedElementTest step 2 SenderGives.asked: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Levels {
  Default,
  ElementsOff,
  Raised,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Extraction {
  Whole,
  Extracted,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Logger {
  OfTheMaterializer,
  OfTheUser,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Level {
  Debug,
  Info,
  Warning,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Event {
  Element(u32),
  UpstreamFinished,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Logged {
  level: Level,
  logger: Logger,
  event: Event,
}

impl Logged {
  /// The record of a `log` operator. The other events of the system are not a matter of the spec.
  fn of(record: &Record) -> Option<Self> {
    let logger = match record.source.as_str() {
      | USER => Logger::OfTheUser,
      | source if source.starts_with(MATERIALIZER) => Logger::OfTheMaterializer,
      | _ => return None,
    };
    let level = match record.level {
      | LogLevel::Debug => Level::Debug,
      | LogLevel::Info => Level::Info,
      | LogLevel::Warning => Level::Warning,
      | other => panic!("the spec has no such level: {other:?}"),
    };
    let text = record.message.strip_prefix(NAME).expect("the name of the operator");
    let event = match text.strip_prefix("Element: ") {
      | Some(element) => Event::Element(element.parse().expect("a number")),
      | None if text == "Upstream finished." => Event::UpstreamFinished,
      | None => panic!("the spec has no such event: {text}"),
    };
    Some(Self { level, logger, event })
  }
}

/// What the two neighbours of the operator see, and what it has logged.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct SeenAndLogged {
  asked: bool,
  got: Vec<Pair>,
  records: Vec<Logged>,
  sender: Sender,
  receiver: Receiver,
}

#[derive(Debug)]
struct Failed;

impl fmt::Display for Failed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the callback failed")
  }
}

impl Error for Failed {}

/// The `extract` of the spec, which fails for [`BAD`].
const fn try_extract(element: u32) -> Result<u32, Failed> {
  if element == BAD {
    return Err(Failed);
  }
  Ok(element * FACTOR)
}

/// The same `extract`, which fails with a panic.
fn extract(element: u32) -> u32 {
  try_extract(element).unwrap_or_else(|failed| panic!("{failed}"))
}

type Logging = FlowWithContext<(u32, u32), u32, u32>;

struct WithContextLog {
  threads: bool,
  /// `extract` fails with an `Err`, and not with a panic.
  fallible: bool,
  running: Option<(SupervisedBench, LogRecords)>,
}

impl WithContextLog {
  const fn on_this_thread() -> Self {
    Self { threads: false, fallible: false, running: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, fallible: false, running: None }
  }

  const fn with_errors() -> Self {
    Self { threads: false, fallible: true, running: None }
  }

  /// The one of the `log` operators that takes the arguments of the spec, and these alone.
  fn logging(&self, step: &dyn StepView, of_the_user: LogPublisher) -> Logging {
    let numbers = Logging::identity();
    let name = "numbers";
    let logging = match (pick(step, "extraction"), pick(step, "logger")) {
      | (Extraction::Whole, Logger::OfTheMaterializer) => numbers.log(name),
      | (Extraction::Whole, Logger::OfTheUser) => numbers.log_with_adapter(name, of_the_user),
      | (Extraction::Extracted, Logger::OfTheMaterializer) if self.fallible => {
        numbers.try_log_with_extract(name, |element| try_extract(*element))
      },
      | (Extraction::Extracted, Logger::OfTheMaterializer) => {
        numbers.log_with_extract(name, |element| extract(*element))
      },
      | (Extraction::Extracted, Logger::OfTheUser) => {
        numbers.log_with_extract_and_adapter(name, |element| extract(*element), of_the_user)
      },
    };
    match pick(step, "levels") {
      | Levels::Default => logging,
      | Levels::ElementsOff => {
        logging.with_attributes(Attributes::log_levels(LogLevelsAttribute::OFF, LogLevel::Debug, LogLevel::Debug))
      },
      | Levels::Raised => {
        logging.with_attributes(Attributes::log_levels(LogLevel::Info, LogLevel::Warning, LogLevel::Error))
      },
    }
  }
}

impl ReplayDriver for WithContextLog {
  type State = SeenAndLogged;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let mut system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      let records = system.log_records();
      let logging = self.logging(step, system.logger(USER));
      let bench = SupervisedBench::start(system, pick(step, "strategy"), |numbers| numbers.via(logging));
      self.running = Some((bench, records));
      return Ok(());
    }
    self.running.as_mut().expect("Start comes first").0.play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let (bench, records) = self.running.as_ref().expect("Start comes first");
    let Seen { asked, got, sender, receiver } = bench.seen();
    let records = records.all().iter().filter_map(Logged::of).collect();
    Ok(SeenAndLogged { asked, got, records, sender, receiver })
  }
}

impl Driver for WithContextLog {
  type State = SeenAndLogged;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<WithContextLog> for SeenAndLogged {
  fn from_driver(driver: &WithContextLog) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for WithContextLog {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some((bench, _)) = &self.running {
      assert_eq!(bench.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_log_replays_the_runs() {
  replay_mbt(SPEC, RUNS, WithContextLog::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_log_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, WithContextLog::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_try_log_replays_the_runs() {
  replay_mbt(SPEC, RUNS_WITH_ERRORS, WithContextLog::with_errors);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_log_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, WithContextLog::on_this_thread);
}
