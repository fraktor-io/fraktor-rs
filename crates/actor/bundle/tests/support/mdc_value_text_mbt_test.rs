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

//! Replays crates/actor/kernel/specs/interface/mdc_value_text_contract.qnt
//! (#3996) on both loggers: each step publishes an event with the diagnostic
//! context that the spec picks. The line that `StdOutLogger` prints for the
//! event, and the fields that `TracingLogger` writes for it, must have the text
//! of the spec for each key.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
  time::Duration,
};

use fraktor_actor::adaptor::TracingLogger;
use fraktor_actor_kernel::kernel::actor::{
  logging::{std_out::StdOutLogger, Info, LogLevel, Mdc, MdcValue},
  Props,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::{differences_after, CapturedEvent, Compared, Differences, Fields, TracingCapture, Trail};

const SPEC: &str = "../kernel/specs/interface/mdc_value_text_contract.qnt";
const MODEL: &str = "mdc_value_text_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (10, 30);
/// The same for the walks that end soon, at the step of a broken model.
const MUTANT_WALKS: (usize, usize) = (5, 10);
/// The logger name of every event. Each name of its own takes one of the
/// callsites that the logger makes at most.
const LOGGER_NAME: &str = "MdcValueTextMbt";
const MESSAGE: &str = "with a context";
/// A text with quotes of its own.
const QUOTING: &str = "say \"hi\"";
/// The number of the values that the spec has.
const VALUES: usize = 20;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Key {
  TicketNumber,
  TicketDesc,
}

impl Key {
  const ALL: [Key; 2] = [Key::TicketNumber, Key::TicketDesc];

  fn name(self) -> &'static str {
    match self {
      | Key::TicketNumber => "ticketNumber",
      | Key::TicketDesc => "ticketDesc",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Text {
  Description,
  Empty,
  NullWord,
  Quoting,
}

impl Text {
  fn text(self) -> &'static str {
    match self {
      | Text::Description => "Custom MDC Values",
      | Text::Empty => "",
      | Text::NullWord => "null",
      | Text::Quoting => QUOTING,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Holder {
  Owned,
  Borrowed,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Value {
  #[serde(rename = "NullString")]
  Null(Holder),
  #[serde(rename = "StringValue")]
  Str {
    text: Text,
    holder: Holder,
    optional: bool,
  },
  Number,
  Custom,
}

/// An object of the application, whose debug text stands for its `toString`.
#[derive(Debug, PartialEq)]
struct Ticket;

impl Value {
  /// The value as a caller puts it in the diagnostic context.
  fn held(self) -> MdcValue {
    match self {
      | Value::Null(Holder::Owned) => MdcValue::new(None::<String>),
      | Value::Null(Holder::Borrowed) => MdcValue::new(None::<&'static str>),
      | Value::Str { text, holder: Holder::Owned, optional: true } => MdcValue::new(Some(text.text().to_owned())),
      | Value::Str { text, holder: Holder::Borrowed, optional: true } => MdcValue::new(Some(text.text())),
      | Value::Str { text, holder: Holder::Owned, optional: false } => MdcValue::new(text.text().to_owned()),
      | Value::Str { text, holder: Holder::Borrowed, optional: false } => MdcValue::new(text.text()),
      | Value::Number => MdcValue::from(3671_i32),
      | Value::Custom => MdcValue::new(Ticket),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Written {
  #[serde(rename = "WroteDescription")]
  Description,
  #[serde(rename = "WroteEmpty")]
  Empty,
  #[serde(rename = "WroteNull")]
  Null,
  #[serde(rename = "WroteQuoting")]
  Quoting,
  #[serde(rename = "WroteNumber")]
  Number,
  #[serde(rename = "WroteCustom")]
  Custom,
  #[serde(rename = "WroteNone")]
  None,
  #[serde(rename = "WroteSome")]
  Some,
  #[serde(rename = "WroteInQuotes")]
  InQuotes,
}

impl Written {
  fn of(text: &str) -> Self {
    match text {
      | "Custom MDC Values" => Written::Description,
      | "" => Written::Empty,
      | "null" => Written::Null,
      | QUOTING => Written::Quoting,
      | "3671" => Written::Number,
      | "Ticket" => Written::Custom,
      | "None" => Written::None,
      | text if text.starts_with("Some(\"") => Written::Some,
      | text if text.starts_with('"') => Written::InQuotes,
      | other => panic!("no logger of the spec writes {other:?}"),
    }
  }
}

/// What each logger wrote for the event of a step.
#[derive(Clone, Debug, Deserialize)]
struct Observed {
  line: BTreeMap<Key, Written>,
  fields: BTreeMap<Key, Written>,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("line", format!("{:?}", self.line)), ("fields", format!("{:?}", self.fields))]
  }
}

/// Keeps the line of the last event.
#[derive(Default)]
struct Console {
  line: RefCell<String>,
}

impl StdOutLogger for Console {
  fn println(&self, line: &str) {
    line.clone_into(&mut self.line.borrow_mut());
  }
}

/// Reads the `[key:value]` of each entry between the source and the message.
fn entries_of(line: &str, source: &str) -> BTreeMap<Key, Written> {
  let (_, rest) = line.split_once(&format!("[{source}]")).expect("the line has the source");
  let mdc = rest.strip_suffix(&format!(" {MESSAGE}")).expect("the line ends with the message");
  if mdc.is_empty() {
    return BTreeMap::new();
  }
  let entries = mdc.strip_prefix('[').and_then(|mdc| mdc.strip_suffix(']')).expect("the entries are in brackets");
  entries
    .split("][")
    .map(|entry| {
      let (name, text) = entry.split_once(':').expect("a colon ends the key");
      let key = Key::ALL.into_iter().find(|key| key.name() == name).expect("a key of the spec");
      (key, Written::of(text))
    })
    .collect()
}

/// A system whose default logger is `TracingLogger`, and a console beside it.
struct Loggers {
  spec: FraktorSpec,
  probe: TestProbe,
  capture: &'static TracingCapture,
  console: Console,
  /// The start of the source of every event, which no other replay has.
  walks: String,
  events: usize,
  observed: Option<Observed>,
  /// The values that the events have had.
  values: Rc<RefCell<BTreeSet<String>>>,
  trail: Rc<RefCell<Trail>>,
}

impl Loggers {
  fn new(walks: String, values: Rc<RefCell<BTreeSet<String>>>, trail: Rc<RefCell<Trail>>) -> Self {
    let capture = TracingCapture::install();
    let mut spec = FraktorSpec::new("MdcValueTextMbt");
    let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
    spec.system().event_stream().start_default_loggers(&[logger], LogLevel::Debug).expect("the loggers start");
    let probe = TestProbe::new(spec.system_mut());
    Self { spec, probe, capture, console: Console::default(), walks, events: 0, observed: None, values, trail }
  }

  fn log(&mut self, context: &BTreeMap<Key, Value>) {
    self.events += 1;
    self.values.borrow_mut().extend(context.values().map(|value| format!("{value:?}")));
    let source = format!("{}-{}", self.walks, self.events);
    let mdc: Mdc = context.iter().map(|(key, value)| (key.name().to_owned(), value.held())).collect();
    let event =
      Info::new(source.clone(), 0, MESSAGE).with_diagnostics(mdc, None).with_logger_name(String::from(LOGGER_NAME));
    self.console.print(&event);
    self.spec.system().event_stream().publish(event);
    let capture = self.capture;
    let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(source.as_str());
    self.probe.await_cond_every(
      || !capture.events(pick).is_empty(),
      Duration::from_secs(5),
      Duration::from_millis(1),
      "the logger writes the event",
    );
    let written = capture.events(pick).remove(0);
    let fields = Key::ALL.into_iter().filter_map(|key| Some((key, Written::of(written.field(key.name())?)))).collect();
    self.observed = Some(Observed { line: entries_of(&self.console.line.borrow(), &source), fields });
  }
}

impl Drop for Loggers {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

/// The value that a step picked for `name`.
fn picked<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}` is not of the spec: {error}"))
}

impl ReplayDriver for Loggers {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    let context = match action {
      | "init" => BTreeMap::new(),
      | "log" => picked::<BTreeSet<Key>>(step, "present")
        .into_iter()
        .map(|key| match key {
          | Key::TicketNumber => (key, picked(step, "number")),
          | Key::TicketDesc => (key, picked(step, "description")),
        })
        .collect(),
      | action if action.starts_with("mutant") => BTreeMap::from([(Key::TicketDesc, picked(step, "description"))]),
      | other => panic!("the replay has no action {other}"),
    };
    self.log(&context);
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(self.observed.clone().expect("a walk starts with init"), &self.trail))
  }
}

impl State<Loggers> for Compared<Observed> {
  fn from_driver(driver: &Loggers) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Loggers {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns where a logger leaves the model, and
/// how many values of the spec the events had.
fn replay(step: &str, walks: (usize, usize), mode: ReplayMode) -> (Differences, usize) {
  let trail = Rc::<RefCell<Trail>>::default();
  let values = Rc::<RefCell<BTreeSet<String>>>::default();
  let driver = Loggers::new(format!("{MODEL}-{step}-{mode:?}"), Rc::clone(&values), Rc::clone(&trail));
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(walks.0),
      max_steps: Some(walks.1),
      seed: "0x3996".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, walks.0 * (walks.1 + 1), "{step}: every step of every walk is replayed");
  let values = values.borrow().len();
  (differences, values)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (differences, values) = replay("step", WALKS, mode);
  assert_eq!(differences, Differences::new(), "a logger leaves the model");
  assert_eq!(values, VALUES, "the walks log every value of the spec");
}

/// Each broken model must part from the loggers at its own step alone, in the
/// output of the one logger that it breaks. A difference has the value of the
/// model first.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, mutant, difference) in [
    ("mutantStepLineWritesNone", "mutantLineWritesNone", ("line", "{TicketDesc: None}", "{TicketDesc: Null}")),
    ("mutantStepLineWritesSome", "mutantLineWritesSome", ("line", "{TicketDesc: Some}", "{TicketDesc: Description}")),
    (
      "mutantStepLineWritesInQuotes",
      "mutantLineWritesInQuotes",
      ("line", "{TicketDesc: InQuotes}", "{TicketDesc: Description}"),
    ),
    ("mutantStepLineLeavesOutNull", "mutantLineLeavesOutNull", ("line", "{}", "{TicketDesc: Null}")),
    ("mutantStepFieldsHaveNone", "mutantFieldsHaveNone", ("fields", "{TicketDesc: None}", "{TicketDesc: Null}")),
    ("mutantStepFieldsHaveSome", "mutantFieldsHaveSome", ("fields", "{TicketDesc: Some}", "{TicketDesc: Description}")),
  ] {
    let expected = differences_after(mutant, &[difference]);
    assert_eq!(replay(walk, MUTANT_WALKS, mode).0, expected, "{walk} parts at `{mutant}`");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mdc_value_text_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mdc_value_text_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn mdc_value_text_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn mdc_value_text_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
