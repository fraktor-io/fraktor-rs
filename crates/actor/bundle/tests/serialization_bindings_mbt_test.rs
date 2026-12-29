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

//! Model-based tests that replay `../kernel/specs/interface/serialization_bindings_contract.qnt` against the
//! serialization extension of a real actor system via `quint-connect`.

mod serialization_support {
  mod test_serializer;

  pub(super) use test_serializer::serializer;
}

use core::result;
use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, io, mem,
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{
      Debug, InitializeLogger, LogEvent, LogLevel, LogMarker, LoggerInitialized, LoggerSpec, LoggersSetup, Warning,
    },
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherConfig, DispatcherKind, Dispatchers},
  message::Message,
  serialization::{
    setup::SerializationSetup, Serialization, SerializationErrorKind, SerializationExtension, SerializationSettings,
  },
};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use serialization_support::serializer;

const SPEC: &str = "../kernel/specs/interface/serialization_bindings_contract.qnt";
const SEED: &str = "0x65";
const SAMPLES: usize = 50;
const STEPS: usize = 11;

/// What the serialization extension names as the source of its events.
const LOG_SOURCE: &str = "org.apache.pekko.serialization.Serialization(";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Serializer {
  Java,
  Noop,
  Noop2,
  Foreign,
}

impl Serializer {
  const fn alias(self) -> &'static str {
    match self {
      | Self::Java => "java",
      | Self::Noop => "test",
      | Self::Noop2 => "test2",
      | Self::Foreign => "other",
    }
  }

  const fn class_name(self) -> &'static str {
    match self {
      | Self::Java => "org.apache.pekko.serialization.DisabledJavaSerializer",
      | Self::Noop => "org.apache.pekko.serialization.NoopSerializer",
      | Self::Noop2 => "org.apache.pekko.serialization.NoopSerializer2",
      | Self::Foreign => "other.SerializerOutsidePekkoPackage",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Class {
  Serializable,
  Marker,
  Marker2,
  AnotherInterface,
  AnotherMessage,
  BothJava,
  BothMarkers,
  PlainMessage,
  Character,
  BigDecimal,
  NoVerification,
}

impl Class {
  /// The classes that `reference.conf` does not name, each behind its supertypes.
  const REGISTERED: [Self; 10] = [
    Self::Marker,
    Self::Marker2,
    Self::AnotherInterface,
    Self::AnotherMessage,
    Self::BothJava,
    Self::BothMarkers,
    Self::PlainMessage,
    Self::Character,
    Self::BigDecimal,
    Self::NoVerification,
  ];

  const fn name(self) -> &'static str {
    match self {
      | Self::Serializable => "java.io.Serializable",
      | Self::Marker => "org.apache.pekko.serialization.SerializationTests$Marker",
      | Self::Marker2 => "org.apache.pekko.serialization.SerializationTests$Marker2",
      | Self::AnotherInterface => "org.apache.pekko.serialization.SerializationTests$AnotherInterface",
      | Self::AnotherMessage => "org.apache.pekko.serialization.SerializationTests$AnotherMessage",
      | Self::BothJava => "org.apache.pekko.serialization.SerializationTests$BothTestSerializableAndJavaSerializable",
      | Self::BothMarkers => {
        "org.apache.pekko.serialization.SerializationTests$BothTestSerializableAndTestSerializable2"
      },
      | Self::PlainMessage => "org.apache.pekko.serialization.SerializationTests$PlainMessage",
      | Self::Character => "java.lang.Character",
      | Self::BigDecimal => "java.math.BigDecimal",
      | Self::NoVerification => "test.org.apache.pekko.serialization.NoVerification",
    }
  }

  const fn direct_supertypes(self) -> &'static [Self] {
    match self {
      | Self::Serializable | Self::Marker | Self::Marker2 | Self::PlainMessage => &[],
      | Self::AnotherInterface => &[Self::Marker],
      | Self::AnotherMessage => &[Self::AnotherInterface],
      | Self::BothJava => &[Self::Marker, Self::Serializable],
      | Self::BothMarkers => &[Self::Marker, Self::Marker2],
      | Self::Character | Self::BigDecimal | Self::NoVerification => &[Self::Serializable],
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Binding {
  class: Class,
  serializer: Serializer,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Told {
  Several,
  JavaInUse,
  NotByPekko,
  Using,
}

#[derive(Clone, Debug, Deserialize)]
struct Event {
  message: Told,
  class: Class,
  serializers: Vec<Serializer>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  #[default]
  NotAsked,
  NotSerializable,
  Found(Serializer),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Configuring,
  Running,
}

#[derive(Clone, Debug, Deserialize)]
struct ModelState {
  phase: Phase,
  bindings: Vec<Binding>,
  answer: Answer,
  events: Vec<Event>,
}

#[derive(Deserialize)]
struct Seen {
  state: ModelState,
}

/// A line of the log with its level and whether it carries the marker SECURITY.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Line {
  level: LogLevel,
  security: bool,
  text: String,
}

impl From<&Event> for Line {
  /// The message of `Serialization.scala:339-364` and `:487-492` for the event of the model.
  fn from(event: &Event) -> Self {
    let class = event.class.name();
    let names: Vec<_> = event.serializers.iter().map(|serializer| serializer.class_name()).collect();
    let names = names.join(", ");
    let (level, security, text) = match event.message {
      | Told::Several => {
        (LogLevel::Warning, true, format!("Multiple serializers found for [{class}], choosing first of: [{names}]"))
      },
      | Told::JavaInUse => (
        LogLevel::Warning,
        true,
        format!(
          "Using the Java serializer for class [{class}] which is not recommended because of performance \
           implications. Use another serializer or disable this warning using the setting \
           'pekko.actor.warn-about-java-serializer-usage'"
        ),
      ),
      | Told::NotByPekko => (
        LogLevel::Warning,
        false,
        format!(
          "Using serializer [{names}] for message [{class}]. Note that this serializer is not implemented by Apache \
           Pekko. It's not recommended to replace serializers for messages provided by Apache Pekko."
        ),
      ),
      | Told::Using => (LogLevel::Debug, false, format!("Using serializer [{names}] for message [{class}]")),
    };
    Self { level, security, text }
  }
}

/// What the log said, and the class that the logger asks for when it hears of several serializers.
#[derive(Default)]
struct Heard {
  lines: Vec<Line>,
  asks: Option<(Arc<Serialization>, Class)>,
}

fn look_up(serialization: &Serialization, class: Class) -> Answer {
  let ty = serialization.types().by_name(class.name()).expect("the setup registers the class");
  match serialization.serializer_for(ty) {
    | Ok(found) => [Serializer::Java, Serializer::Noop, Serializer::Noop2, Serializer::Foreign]
      .into_iter()
      .find(|serializer| serializer.class_name() == found.class_name())
      .map(Answer::Found)
      .expect("a serializer of the setup"),
    | Err(error) => {
      assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
      Answer::NotSerializable
    },
  }
}

/// Runs on the thread that logs, so that it hears of an event before `log` returns.
struct Listener(Arc<Mutex<Heard>>);

impl Listener {
  fn hear(&self, event: &dyn LogEvent) {
    if !event.log_source().starts_with(LOG_SOURCE) {
      return;
    }
    let security = event.marker().is_some_and(|marker| *marker == LogMarker::security());
    let text = event.message().unwrap_or_default().to_owned();
    let asks = {
      let mut heard = self.0.lock().unwrap();
      let asks = if text.starts_with("Multiple serializers") { heard.asks.take() } else { None };
      heard.lines.push(Line { level: event.level(), security, text });
      asks
    };
    if let Some((serialization, class)) = asks {
      look_up(&serialization, class);
    }
  }
}

impl Actor for Listener {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      let sender = context.sender();
      context.tell(&sender, LoggerInitialized);
    } else if let Some(warning) = message.downcast_ref::<Warning>() {
      self.hear(warning);
    } else if let Some(debug) = message.downcast_ref::<Debug>() {
      self.hear(debug);
    }
    Ok(())
  }
}

/// A started actor system with the bindings of a walk.
struct Running {
  heard: Arc<Mutex<Heard>>,
  serialization: Arc<Serialization>,
  _system: ActorSystem,
}

impl Running {
  fn start(settings: SerializationSettings, rows: &[Binding]) -> Self {
    let heard = Arc::new(Mutex::new(Heard::default()));
    let told = Arc::clone(&heard);
    let logger = LoggerSpec::new("listener", Props::new(move || Listener(Arc::clone(&told))));
    let calling_thread =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let own = [Serializer::Noop, Serializer::Noop2, Serializer::Foreign];
    let setup = SerializationSetup::new(|cx| {
      for class in Class::REGISTERED {
        cx.types().register_abstract(class.name());
        for supertype in class.direct_supertypes() {
          cx.types().declare_subclass(class.name(), supertype.name());
        }
      }
      let marker = "org.apache.pekko.actor.NoSerializationVerificationNeeded";
      cx.types().declare_subclass(Class::NoVerification.name(), marker);
      Vec::new()
    });
    let setup = own.iter().zip(9_998..).fold(setup, |setup, (own, id)| {
      let name = own.class_name();
      setup.with_named_factory(name, move |_| serializer(id, name))
    });
    let settings = own
      .iter()
      .fold(settings, |settings, serializer| settings.with_serializer(serializer.alias(), serializer.class_name()));
    let settings =
      rows.iter().fold(settings, |settings, row| settings.with_binding(row.class.name(), row.serializer.alias()));
    let setup = ActorSystemSetup::empty()
      .with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread))
      .with_setup(
        LoggersSetup::defaults().with_loggers(vec![logger]).with_loggers_dispatcher(CALLING_THREAD_DISPATCHER_ID),
      )
      .with_setup(settings)
      .with_setup(setup);
    let system = ActorSystem::with_setup("SerializationBindings", Arc::new(ChannelBoundary::new()), setup);
    system.event_stream().set_log_level(LogLevel::Debug);
    let serialization = system.extension(&SerializationExtension).expect("the library extension is loaded at startup");
    Self { heard, serialization, _system: system }
  }

  /// The bindings of the walk and the one of `java.io.Serializable`, in the order of the extension.
  fn bindings(&self) -> Vec<(String, String)> {
    let own = |name: &str| name == Class::Serializable.name() || Class::REGISTERED.iter().any(|c| c.name() == name);
    let bindings = self.serialization.bindings().iter().filter(|(ty, _)| own(ty.name()));
    bindings.map(|(ty, serializer)| (ty.name().to_owned(), serializer.class_name().to_owned())).collect()
  }
}

#[derive(Debug)]
struct Divergence {
  action: String,
  field: &'static str,
}

#[derive(Debug, Default)]
struct Walks {
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
  compared: BTreeSet<String>,
}

/// What the real system shows after a step.
#[derive(Clone, Debug, Default)]
struct Shown {
  bindings: Vec<(String, String)>,
  answer: Answer,
  lines: Vec<Line>,
}

fn first_differing_field(model: &ModelState, real: &Shown) -> Option<&'static str> {
  let bindings = model.bindings.iter().filter(|_| model.phase == Phase::Running);
  let bindings: Vec<_> =
    bindings.map(|row| (row.class.name().to_owned(), row.serializer.class_name().to_owned())).collect();
  let lines: Vec<_> = model.events.iter().map(Line::from).collect();
  [("bindings", bindings != real.bindings), ("answer", model.answer != real.answer), ("events", lines != real.lines)]
    .into_iter()
    .find_map(|(field, differs)| differs.then_some(field))
}

impl Walks {
  fn compare(&mut self, model: &ModelState, real: &Shown) {
    if self.diverged {
      return;
    }
    self.compared.insert(self.action.clone());
    self.compared.extend(model.events.iter().map(|event| format!("{:?}", event.message)));
    if let Some(field) = first_differing_field(model, real) {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), field });
    }
  }
}

#[derive(Debug)]
enum Side {
  Model(ModelState),
  Real(Shown, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Seen::deserialize(deserializer).map(|seen| Self::Model(seen.state))
  }
}

impl PartialEq for Side {
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    walks.borrow_mut().compare(model, real);
    true
  }
}

impl Eq for Side {}

#[derive(Default)]
struct SerializationBindingsDriver {
  settings: SerializationSettings,
  rows: Vec<Binding>,
  running: Option<Running>,
  shown: Shown,
  walks: Rc<RefCell<Walks>>,
}

impl SerializationBindingsDriver {
  fn configure(&mut self, usage: bool, no_verification: bool) {
    let settings = SerializationSettings::default()
      .with_warn_about_java_serializer_usage(usage)
      .with_warn_on_no_serialization_verification(no_verification);
    *self = Self { settings, walks: Rc::clone(&self.walks), ..Self::default() };
  }

  fn start(&mut self) {
    let running = Running::start(self.settings.clone(), &self.rows);
    self.shown.bindings = running.bindings();
    self.shown.lines = mem::take(&mut running.heard.lock().unwrap().lines);
    self.running = Some(running);
  }

  fn look_up(&mut self, class: Class, overlapped: bool) {
    let running = self.running.as_ref().expect("the system has started");
    running.heard.lock().unwrap().asks = overlapped.then(|| (Arc::clone(&running.serialization), class));
    self.shown.answer = look_up(&running.serialization, class);
    let mut heard = running.heard.lock().unwrap();
    assert!(heard.asks.take().is_none(), "the logger has asked for the class");
    self.shown.lines = mem::take(&mut heard.lines);
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("pick `{name}`: {error}"))
}

impl State<SerializationBindingsDriver> for Side {
  fn from_driver(driver: &SerializationBindingsDriver) -> Result<Self> {
    Ok(Self::Real(driver.shown.clone(), Rc::clone(&driver.walks)))
  }
}

impl ReplayDriver for SerializationBindingsDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.walks.borrow_mut().action = action.to_owned();
    if action == "init" {
      self.walks.borrow_mut().diverged = false;
      self.configure(pick(step, "usage"), pick(step, "noVerification"));
      return Ok(());
    }
    if self.walks.borrow().diverged {
      return Ok(());
    }
    match action {
      | "bind" => self.rows.push(pick(step, "binding")),
      | "start" | "mutantUnsorted" => self.start(),
      | "lookup" => self.look_up(pick(step, "class"), false),
      | "overlap" | "mutantBothLog" => self.look_up(Class::BothMarkers, true),
      | "mutantQuietChoice" => self.look_up(Class::BothMarkers, false),
      | "mutantJavaFirst" => self.look_up(Class::BothJava, false),
      | "mutantForgets" => self.look_up(Class::BigDecimal, false),
      | "mutantIgnoresNoVerification" => self.look_up(Class::NoVerification, false),
      | "mutantQuietForeign" => self.look_up(Class::AnotherMessage, false),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SerializationBindingsDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn mode_from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

/// Plays the walks of the model that take `step`.
fn replay(step: &str, mode: ReplayMode) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let driver = SerializationBindingsDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: format!("serialization_bindings {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("serialization_bindings_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if mode == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  walks.take()
}

// Pekko's `putIfAbsent` (`Serialization.scala:352-368`): of two lookups that overlap, the one that comes
// first logs its answer, and the other one takes it.
#[test]
fn of_two_lookups_that_overlap_one_logs_the_answer() {
  let rows = vec![
    Binding { class: Class::Marker, serializer: Serializer::Foreign },
    Binding { class: Class::Marker2, serializer: Serializer::Noop2 },
  ];
  let mut driver = SerializationBindingsDriver { rows, ..SerializationBindingsDriver::default() };
  driver.start();
  let foreign = |class| Line::from(&Event { message: Told::NotByPekko, class, serializers: vec![Serializer::Foreign] });
  assert_eq!(driver.shown.lines, [foreign(Class::Marker)]);

  driver.look_up(Class::BothMarkers, true);
  let several = Line::from(&Event {
    message: Told::Several,
    class: Class::BothMarkers,
    serializers: vec![Serializer::Foreign, Serializer::Noop2],
  });
  assert_eq!(driver.shown.answer, Answer::Found(Serializer::Foreign));
  assert_eq!(driver.shown.lines, [several.clone(), several, foreign(Class::BothMarkers)]);

  driver.look_up(Class::BothMarkers, false);
  assert_eq!(driver.shown.answer, Answer::Found(Serializer::Foreign));
  assert_eq!(driver.shown.lines, []);
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("walk", mode);
  assert!(walks.found.is_empty(), "the system diverged from the model: {:#?}", walks.found.first());
  for reached in ["bind", "start", "lookup", "overlap", "Several", "JavaInUse", "NotByPekko", "Using"] {
    assert!(walks.compared.contains(reached), "no walk reached `{reached}`: {:?}", walks.compared);
  }
}

/// The walks with a mutant, the action that breaks the rule, and the field that shows it.
const MUTANTS: [(&str, (&str, &str)); 7] = [
  ("mutantStepUnsorted", ("mutantUnsorted", "bindings")),
  ("mutantStepJavaFirst", ("mutantJavaFirst", "answer")),
  ("mutantStepForgets", ("mutantForgets", "events")),
  ("mutantStepBothLog", ("mutantBothLog", "events")),
  ("mutantStepQuietChoice", ("mutantQuietChoice", "events")),
  ("mutantStepIgnoresNoVerification", ("mutantIgnoresNoVerification", "events")),
  ("mutantStepQuietForeign", ("mutantQuietForeign", "events")),
];

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (step, expected) in MUTANTS {
    let found = replay(step, mode).found;
    assert!(!found.is_empty(), "{step}: mutant was not rejected");
    for divergence in &found {
      assert_eq!(
        (divergence.action.as_str(), divergence.field),
        expected,
        "{step}: expected divergence at {expected:?}, got ({}, {})",
        divergence.action,
        divergence.field
      );
    }
  }
}

#[test]
fn a_real_system_follows_the_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn a_real_system_differs_from_each_mutant_in_the_cached_walks() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn serialization_bindings_mbt() {
  assert_matches_the_model(mode_from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn serialization_bindings_mbt_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_from_env());
}
