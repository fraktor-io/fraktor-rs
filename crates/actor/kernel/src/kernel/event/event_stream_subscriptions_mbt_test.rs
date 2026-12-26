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

//! Replays `specs/event_stream_subscriptions.qnt` through the event stream.

use crate::kernel::actor::address::AddressDisplay;
use alloc::{
  collections::BTreeSet,
  format,
  string::{String, ToString},
  vec::Vec,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::{mpsc, EventStream};
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::logging::{Debug, Error, Info, InitializeLogger, LogEvent, LogLevel, LoggerInitialized, Warning},
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{assert_rejects_run_mutants, pick_enum, run_mbt, ChannelBoundary, RunMutant},
};

use core::result;
use core::slice;
use core::time::Duration;
use std::env;
use std::io;
use std::thread;
use std::time::Instant;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/event_stream_subscriptions_contract.qnt";
const SEED: &str = "0x888";
const LATE_HIERARCHY: &str = "lateHierarchyTest";
const LOWER_LOGGER_RESTART: &str = "lowerLoggerRestartTest";
const PUBLISH_FROM_NO_SENDER: &str = "publishFromNoSenderTest";
const START_LOGGERS_ASK: &str = "startLoggersAskFromATemporaryReplyTest";
const SILENT_LOGGER: &str = "silentLoggerIsNotStartedTest";
const WRONG_LOGGER: &str = "wrongLoggerIsNotStartedTest";
const ANSWERING_LOGGER: &str = "answeringLoggerStartsTest";
const START_LOGGERS_DEBUG: &str = "startLoggersPublishesDebugTest";
const ANSWERING_STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const SILENT_STARTUP_TIMEOUT: Duration = Duration::from_millis(20);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

struct Parent;
struct Child;
struct Leaf;

#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Channel {
  Parent,
  Child,
  Leaf,
}

impl Channel {
  fn event_class(&self) -> EventClass {
    match self {
      | Self::Parent => EventClass::of::<Parent>(),
      | Self::Child => EventClass::of::<Child>(),
      | Self::Leaf => EventClass::of::<Leaf>(),
    }
  }

  fn publish(self, stream: &EventStream) {
    match self {
      | Self::Parent => stream.publish(Parent),
      | Self::Child => stream.publish(Child),
      | Self::Leaf => stream.publish(Leaf),
    }
  }
}

#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Link {
  ChildToParent,
  LeafToChild,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Recipient {
  First,
  Second,
  Logger,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Level {
  Error,
  Warning,
  Info,
  Debug,
}

impl Level {
  fn publish(self, stream: &EventStream) {
    let source = String::from("EventStreamSubscriptionsMbt");
    match self {
      | Self::Error => stream.publish(Error::new(source, 0, "error")),
      | Self::Warning => stream.publish(Warning::new(source, 0, "warning")),
      | Self::Info => stream.publish(Info::new(source, 0, "info")),
      | Self::Debug => stream.publish(Debug::new(source, 0, "debug")),
    }
  }
}

impl From<Level> for LogLevel {
  fn from(level: Level) -> Self {
    match level {
      | Level::Error => Self::Error,
      | Level::Warning => Self::Warning,
      | Level::Info => Self::Info,
      | Level::Debug => Self::Debug,
    }
  }
}

impl TryFrom<LogLevel> for Level {
  type Error = io::Error;

  fn try_from(level: LogLevel) -> result::Result<Self, io::Error> {
    match level {
      | LogLevel::Off => Err(io::Error::other("the model sets no OFF level")),
      | LogLevel::Error => Ok(Self::Error),
      | LogLevel::Warning => Ok(Self::Warning),
      | LogLevel::Info => Ok(Self::Info),
      | LogLevel::Debug => Ok(Self::Debug),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Sender {
  NoSender,
  Subscriber,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Asker {
  TemporaryReply,
  LoggerItself,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Outcome {
  NoStart,
  Started,
  NotStarted,
}

/// How the replay's logger answers `InitializeLogger`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Answer {
  LoggerInitialized,
  Nothing,
  SomethingElse,
}

impl Answer {
  const fn startup_timeout(self) -> Duration {
    match self {
      | Self::LoggerInitialized | Self::SomethingElse => ANSWERING_STARTUP_TIMEOUT,
      | Self::Nothing => SILENT_STARTUP_TIMEOUT,
    }
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum LoggerLevel {
  Unset,
  At { level: Level },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum StartDebug {
  LoggerStarted,
  DefaultLoggersStarted,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  log_level: LoggerLevel,
  delivered: Vec<Recipient>,
  senders: BTreeSet<Sender>,
  asked_from: BTreeSet<Asker>,
  start: Outcome,
  warned: bool,
  start_debugs: BTreeSet<StartDebug>,
}

type Mutant = RunMutant<'static, Observation>;

struct World {
  system: ActorSystem,
  stream: EventStream,
  recipients: [ActorRef; 3],
  inbox: mpsc::Receiver<(Recipient, Option<ActorRef>)>,
  asks: mpsc::Receiver<Option<ActorRef>>,
  answer: Arc<spin::Mutex<Answer>>,
  reply_delay: Arc<spin::Mutex<Duration>>,
  warnings: mpsc::Receiver<()>,
  debugs: mpsc::Receiver<StartDebug>,
  delivered: Vec<Recipient>,
  senders: BTreeSet<Sender>,
  asked_from: BTreeSet<Asker>,
  start: Outcome,
  warned: bool,
  start_debugs: BTreeSet<StartDebug>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("EventStreamSubscriptionsMbt", Arc::new(ChannelBoundary::new()));
    let stream = EventStream::new(system.downgrade(), false);
    let (sender, inbox) = mpsc::channel();
    let (ask, asks) = mpsc::channel();
    let answer = Arc::new(spin::Mutex::new(Answer::LoggerInitialized));
    let reply_delay = Arc::new(spin::Mutex::new(Duration::ZERO));
    let recipients = [Recipient::First, Recipient::Second, Recipient::Logger].map(|who| {
      let sender = sender.clone();
      let ask = ask.clone();
      let answer = Arc::clone(&answer);
      let reply_delay = Arc::clone(&reply_delay);
      system.function_ref(&format!("{who:?}"), move |from: Option<&ActorRef>, message: Message| {
        if message.is::<InitializeLogger>() {
          ask.send(from.cloned()).expect("the replay is still recording asks");
          let delay = *reply_delay.lock();
          if !delay.is_zero() {
            thread::sleep(delay);
          }
          let reply = *answer.lock();
          if let Some(asker) = from {
            match reply {
              | Answer::LoggerInitialized => asker.tell(LoggerInitialized, asker.no_sender()),
              | Answer::SomethingElse => asker.tell("hello", asker.no_sender()),
              | Answer::Nothing => {},
            }
          }
        } else {
          sender.send((who, from.cloned())).expect("the replay is still recording deliveries");
        }
      })
    });
    let (warned, warnings) = mpsc::channel();
    let warning_recorder = system.function_ref("warnings", move |_: Option<&ActorRef>, message: Message| {
      if message
        .downcast_ref::<Warning>()
        .is_some_and(|warning| warning.message().is_some_and(|text| text.contains("did not respond within")))
      {
        warned.send(()).expect("the replay is still recording warnings");
      }
    });
    stream.subscribe(Some(warning_recorder), EventClass::of::<Warning>());
    let expected_source =
      format!("EventStream({})", AddressDisplay::new(system.dead_letters().path().root().address()));
    let (debug_tx, debugs) = mpsc::channel();
    let debug_recorder = system.function_ref("start_debugs", move |_: Option<&ActorRef>, message: Message| {
      if let Some(debug) = message.downcast_ref::<Debug>() {
        if debug.log_source() == expected_source {
          if debug.message() == Some("logger Logger started") {
            debug_tx.send(StartDebug::LoggerStarted).expect("the replay is still recording debugs");
          } else if debug.message() == Some("Default Loggers started") {
            debug_tx.send(StartDebug::DefaultLoggersStarted).expect("the replay is still recording debugs");
          }
        }
      }
    });
    stream.subscribe(Some(debug_recorder), EventClass::of::<Debug>());
    Self {
      system,
      stream,
      recipients,
      inbox,
      asks,
      answer,
      reply_delay,
      warnings,
      debugs,
      delivered: Vec::new(),
      senders: BTreeSet::new(),
      asked_from: BTreeSet::new(),
      start: Outcome::NoStart,
      warned: false,
      start_debugs: BTreeSet::new(),
    }
  }

  /// Starts the replay's logger at the step's level, answering as `answer`.
  fn start_logger(&mut self, step: &dyn StepView, answer: Answer) -> Result {
    let level: Level = pick_enum(step, "level")?;
    self.run_logger_start(level, answer);
    Ok(())
  }

  /// Runs `start_default_loggers` for the replay's logger with `answer`.
  fn run_logger_start(&mut self, level: Level, answer: Answer) {
    *self.answer.lock() = answer;
    self.stream.set_logger_startup_timeout(dilated(answer.startup_timeout()));
    let logger = &self.recipients[Recipient::Logger as usize];
    let started = self.stream.start_default_loggers(slice::from_ref(logger), level.into());
    self.start = if started.is_ok() { Outcome::Started } else { Outcome::NotStarted };
  }

  /// Drains system messages and updates the step observation fields.
  fn collect_observations(&mut self) -> Result {
    self.system.run_until_idle();
    self.delivered.clear();
    self.senders.clear();
    for (who, from) in self.inbox.try_iter().collect::<Vec<_>>() {
      self.delivered.push(who);
      self.senders.insert(match from {
        | None => Sender::NoSender,
        | Some(from) if from == self.recipients[who as usize] => Sender::Subscriber,
        | Some(from) => return Err(io::Error::other(format!("{who:?} received an event from {from}")).into()),
      });
    }
    self.delivered.sort_unstable();
    self.warned = self.warnings.try_iter().count() > 0;
    self.start_debugs = self.debugs.try_iter().collect();
    self.asked_from.clear();
    let logger = &self.recipients[Recipient::Logger as usize];
    for from in self.asks.try_iter().collect::<Vec<_>>() {
      self.asked_from.insert(match from {
        | Some(from) if &from == logger => Asker::LoggerItself,
        | Some(from) if from.path().elements().first().map(String::as_str) == Some("temp") => Asker::TemporaryReply,
        | other => return Err(io::Error::other(format!("the logger was asked from {other:?}")).into()),
      });
    }
    Ok(())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.start = Outcome::NoStart;
    match step.action_taken() {
      | "Subscribe" => {
        let who: Recipient = pick_enum(step, "who")?;
        let channel: Channel = pick_enum(step, "channel")?;
        self.stream.subscribe(Some(self.recipients[who as usize].clone()), channel.event_class());
      },
      | "Declare" => match pick_enum(step, "link")? {
        | Link::ChildToParent => self.stream.declare_subclass::<Child, Parent>(),
        | Link::LeafToChild => self.stream.declare_subclass::<Leaf, Child>(),
      },
      | "Publish" => pick_enum::<Channel>(step, "channel")?.publish(&self.stream),
      | "StartLoggers" => self.start_logger(step, Answer::LoggerInitialized)?,
      | "StartSilentLogger" => self.start_logger(step, Answer::Nothing)?,
      | "StartWrongLogger" => self.start_logger(step, Answer::SomethingElse)?,
      | "PublishLog" => pick_enum::<Level>(step, "level")?.publish(&self.stream),
      | other => return Err(io::Error::other(format!("unexpected event stream action `{other}`")).into()),
    }
    self.collect_observations()
  }
}

#[derive(Default)]
struct SubscriptionDriver(Option<World>);

impl ReplayDriver for SubscriptionDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["observed"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = Some(World::new());
      return Ok(());
    }
    self.0.as_mut().expect("the trace initializes the stream").step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SubscriptionDriver {
  type State = Observation;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SubscriptionDriver> for Observation {
  fn from_driver(driver: &SubscriptionDriver) -> Result<Self> {
    let world = driver.0.as_ref().expect("the trace initializes the stream");
    let log_level = match world.stream.log_level() {
      | Some(level) => LoggerLevel::At { level: Level::try_from(level)? },
      | None => LoggerLevel::Unset,
    };
    Ok(Self {
      log_level,
      delivered: world.delivered.clone(),
      senders: world.senders.clone(),
      asked_from: world.asked_from.clone(),
      start: world.start,
      warned: world.warned,
      start_debugs: world.start_debugs.clone(),
    })
  }
}

fn replay(test: &str) {
  let config = Config {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some(String::from("event_stream_subscriptions")),
      test: test.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, SubscriptionDriver::default())
    } else {
      run_test(SubscriptionDriver::default(), config)
    }
  }
  .unwrap();
}

#[test]
fn answering_logger_starts_survive_scheduling_jitter_past_silent_timeout() {
  let mut world = World::new();
  world.run_logger_start(Level::Warning, Answer::LoggerInitialized);
  world.collect_observations().unwrap();
  assert_eq!(world.start, Outcome::Started);
  assert!(!world.warned);

  *world.reply_delay.lock() = dilated(Duration::from_millis(30));
  world.run_logger_start(Level::Info, Answer::SomethingElse);
  world.collect_observations().unwrap();
  assert_eq!(world.start, Outcome::NotStarted);
  assert!(!world.warned, "answering StartWrongLogger must not time out under 30ms jitter");
  assert!(world.delivered.is_empty());
  assert!(world.senders.is_empty());
  assert_eq!(world.stream.log_level(), Some(LogLevel::Warning));

  world.run_logger_start(Level::Debug, Answer::LoggerInitialized);
  world.collect_observations().unwrap();
  assert_eq!(world.start, Outcome::Started);
  assert!(!world.warned, "answering StartLoggers must not time out under 30ms jitter");
  assert_eq!(world.delivered, [Recipient::Logger, Recipient::Logger]);
  assert_eq!(world.start_debugs, BTreeSet::from([StartDebug::LoggerStarted, StartDebug::DefaultLoggersStarted]));
}

#[test]
fn silent_logger_still_times_out_and_warns_at_short_timeout() {
  let mut world = World::new();
  world.run_logger_start(Level::Warning, Answer::LoggerInitialized);
  world.collect_observations().unwrap();

  let started = Instant::now();
  world.run_logger_start(Level::Info, Answer::Nothing);
  world.collect_observations().unwrap();
  assert_eq!(world.start, Outcome::NotStarted);
  assert!(world.warned);
  assert_eq!(world.delivered, [Recipient::Logger]);
  assert_eq!(world.senders, BTreeSet::from([Sender::NoSender]));
  assert!(started.elapsed() < dilated(Duration::from_secs(1)));

  // Negative control: when the configured timeout is shorter than the reply delay,
  // even an answering logger times out and publishes the Warning.
  *world.reply_delay.lock() = dilated(Duration::from_millis(30));
  *world.answer.lock() = Answer::SomethingElse;
  world.stream.set_logger_startup_timeout(dilated(Duration::from_millis(10)));
  let logger = world.recipients[Recipient::Logger as usize].clone();
  let outcome = world.stream.start_default_loggers(slice::from_ref(&logger), LogLevel::Info);
  world.collect_observations().unwrap();
  assert!(outcome.is_err());
  assert!(world.warned);
  assert_eq!(world.delivered, [Recipient::Logger]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_subscriptions_match_quint() {
  run_mbt("event_stream_subscriptions", SPEC, None, SEED, 80, 20, SubscriptionDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn late_hierarchy_reaches_existing_channels() {
  replay(LATE_HIERARCHY);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lower_logger_restart_drops_old_subscriptions() {
  replay(LOWER_LOGGER_RESTART);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn publish_reaches_subscribers_from_no_sender() {
  replay(PUBLISH_FROM_NO_SENDER);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn start_default_loggers_asks_from_a_temporary_reply() {
  replay(START_LOGGERS_ASK);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_logger_that_does_not_answer_is_not_started() {
  replay(SILENT_LOGGER);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_logger_that_answers_something_else_is_not_started() {
  replay(WRONG_LOGGER);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_logger_that_answers_starts() {
  replay(ANSWERING_LOGGER);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn start_default_loggers_publishes_start_debug_events() {
  replay(START_LOGGERS_DEBUG);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_subscriptions_reject_each_mutant() {
  assert_rejects_run_mutants(
    SPEC,
    SEED,
    &[
      Mutant {
        name: "late-link-leaves-existing-channels",
        from: "channels: addRecipients(t.channels, edges, edge._1, inherited)",
        to: "channels: if (link == ChildToParent) t.channels else addRecipients(t.channels, edges, edge._1, inherited)",
        run: LATE_HIERARCHY,
        at: "Publish",
        differs: |model, rust| {
          model.delivered == [Recipient::Second] && rust.delivered == [Recipient::First, Recipient::Second]
        },
      },
      Mutant {
        name: "restart-keeps-old-log-channels",
        from: "logChannels: acceptedLevels(level)",
        to: "logChannels: t.logChannels.union(acceptedLevels(level))",
        run: LOWER_LOGGER_RESTART,
        at: "PublishLog",
        differs: |model, rust| model.delivered == [Recipient::Logger] && rust.delivered.is_empty(),
      },
      Mutant {
        name: "publish-from-the-subscriber",
        from: "publishFrom(channel, NoSender, Publish({ channel: channel }))",
        to: "publishFrom(channel, Subscriber, Publish({ channel: channel }))",
        run: PUBLISH_FROM_NO_SENDER,
        at: "Publish",
        differs: |model, rust| {
          model.senders == BTreeSet::from([Sender::Subscriber]) && rust.senders == BTreeSet::from([Sender::NoSender])
        },
      },
      Mutant {
        name: "start-loggers-from-the-logger",
        from: "startLoggersFrom(level, TemporaryReply, StartLoggers({ level: level }))",
        to: "startLoggersFrom(level, LoggerItself, StartLoggers({ level: level }))",
        run: START_LOGGERS_ASK,
        at: "StartLoggers",
        differs: |model, rust| {
          model.asked_from == BTreeSet::from([Asker::LoggerItself])
            && rust.asked_from == BTreeSet::from([Asker::TemporaryReply])
        },
      },
      Mutant {
        name: "start-without-waiting",
        from: "startFailing(level, true, StartSilentLogger({ level: level }))",
        to: "startLoggersFrom(level, TemporaryReply, StartSilentLogger({ level: level }))",
        run: SILENT_LOGGER,
        at: "StartSilentLogger",
        differs: |model, rust| model.start == Outcome::Started && rust.start == Outcome::NotStarted,
      },
      Mutant {
        name: "start-after-an-unexpected-reply",
        from: "startFailing(level, false, StartWrongLogger({ level: level }))",
        to: "startLoggersFrom(level, TemporaryReply, StartWrongLogger({ level: level }))",
        run: WRONG_LOGGER,
        at: "StartWrongLogger",
        differs: |model, rust| model.start == Outcome::Started && rust.start == Outcome::NotStarted && !rust.warned,
      },
      Mutant {
        name: "start-without-debug",
        from: "startDebugs: Set(LoggerStarted, DefaultLoggersStarted)",
        to: "startDebugs: Set()",
        run: START_LOGGERS_DEBUG,
        at: "StartLoggers",
        differs: |model, rust| {
          model.start_debugs.is_empty()
            && rust.start_debugs == BTreeSet::from([StartDebug::LoggerStarted, StartDebug::DefaultLoggersStarted])
        },
      },
    ],
    SubscriptionDriver::default,
  );
}
