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

//! 1:1 `quint-connect` model-based tests that replay
//! `specs/impl/std_tracing_callsites_impl.qnt` against the real table, with negative
//! controls that name the first divergence of each walk of a broken model.
//!
//! Each walk starts with a table that has room for two more shapes, and with a
//! subscriber of its own. Compared after every step: which callsite the event
//! used, which shape the subscriber saw, how often it was asked, and how many
//! callsites the walk made.

use std::{
  cell::RefCell,
  collections::HashMap,
  env, io, ptr,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicU8, Ordering},
    Arc, Mutex, PoisonError,
  },
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::IgnoredAny, Deserialize, Deserializer};
use tracing_core::{
  callsite::rebuild_interest_cache,
  dispatcher::{self, Dispatch},
  event::Event,
  metadata::{Level, Metadata},
  span,
  subscriber::{Interest, Subscriber},
};

use super::{
  super::{leak, table, Shape, FALLBACK_TARGET, MAX_CALLSITES, MAX_SHAPE_BYTES},
  own_table,
};
use crate::tracing_callsites::{callsite, fallback, RuntimeCallsite};

const SPEC: &str = "specs/impl/std_tracing_callsites_impl.qnt";
const MAIN: &str = "std_tracing_callsites_replay";
const SEED: &str = "0x2535";
const SAMPLES: usize = 100;
const STEPS: usize = 14;
/// The model's `CAP`.
const ROOM: usize = 2;
const TARGET: &str = "std_tracing_callsites";
const OTHER_TARGET: &str = "std_tracing_callsites::other";

const NEVER: u8 = 0;
const SOMETIMES: u8 = 1;
const ALWAYS: u8 = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  used: i64,
  seen: i64,
  asked: i64,
  made: usize,
}

const FRESH: Observed = Observed { used: -1, seen: -1, asked: 0, made: 0 };

/// A subscriber that answers what the walk wants and keeps what it is sent.
#[derive(Default)]
struct Listener {
  wanted: AtomicU8,
  asked: Mutex<i64>,
  seen: Mutex<Option<i64>>,
}

/// Returns the model's number of the shape that `metadata` describes.
fn shape_of(metadata: &Metadata<'_>) -> i64 {
  let fields = metadata.fields().len();
  match (metadata.target(), *metadata.level(), fields) {
    | (FALLBACK_TARGET, _, 3) => 0,
    | (TARGET, Level::INFO, 1) => 1,
    | (TARGET, Level::DEBUG, 1) => 2,
    | (TARGET, Level::INFO, 2) => 3,
    | (OTHER_TARGET, Level::INFO, 1) => 4,
    | other => panic!("no shape of the model is {other:?}"),
  }
}

impl Subscriber for Listener {
  fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
    match self.wanted.load(Ordering::SeqCst) {
      | NEVER => Interest::never(),
      | ALWAYS => Interest::always(),
      | _ => Interest::sometimes(),
    }
  }

  fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
    *self.asked.lock().unwrap_or_else(PoisonError::into_inner) += 1;
    self.wanted.load(Ordering::SeqCst) != NEVER
  }

  fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
    span::Id::from_u64(1)
  }

  fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

  fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

  fn event(&self, event: &Event<'_>) {
    *self.seen.lock().unwrap_or_else(PoisonError::into_inner) = Some(shape_of(event.metadata()));
  }

  fn enter(&self, _span: &span::Id) {}

  fn exit(&self, _span: &span::Id) {}
}

/// Fills the table up to the last [`ROOM`] places with shapes no walk uses.
fn fill_table() {
  let filler = leak(Level::TRACE, "filler", &["message"]);
  let filled: HashMap<Shape, &'static RuntimeCallsite> = (0..MAX_CALLSITES - ROOM)
    .map(|index| (Shape { level: Level::TRACE, target: format!("filler{index}"), fields: Vec::new() }, filler))
    .collect();
  *table().lock().unwrap_or_else(PoisonError::into_inner) = filled;
}

struct Replay {
  listener: Arc<Listener>,
  dispatch: Dispatch,
  numbered: Vec<&'static RuntimeCallsite>,
  used: i64,
}

impl Replay {
  fn new() -> Self {
    fill_table();
    let listener = Arc::new(Listener::default());
    listener.wanted.store(SOMETIMES, Ordering::SeqCst);
    let dispatch = Dispatch::new(Arc::clone(&listener));
    Self { listener, dispatch, numbered: Vec::new(), used: -1 }
  }

  fn want(&self, wanted: u8) {
    self.listener.wanted.store(wanted, Ordering::SeqCst);
    dispatcher::with_default(&self.dispatch, rebuild_interest_cache);
  }

  /// Sends one event as the logger does: through the callsite of its shape, or
  /// through the fallback when it gets none.
  fn log(&mut self, level: Level, target: &str, fields: &[&str]) {
    *self.listener.seen.lock().unwrap_or_else(PoisonError::into_inner) = None;
    // A callsite asks the subscriber of the thread that makes it.
    let found = dispatcher::with_default(&self.dispatch, || {
      let found = callsite(level, target, fields);
      match found {
        | Some(made) => made.dispatch(fields),
        | None => fallback(level).dispatch(&["message", target, ""]),
      }
      found
    });
    self.used = found.map_or(0, |made| self.number(made));
  }

  fn number(&mut self, made: &'static RuntimeCallsite) -> i64 {
    let known = self.numbered.iter().position(|known| ptr::eq(*known, made));
    let index = known.unwrap_or_else(|| {
      self.numbered.push(made);
      self.numbered.len() - 1
    });
    i64::try_from(index + 1).expect("the number of a callsite fits i64")
  }

  fn apply(&mut self, action: &str) -> Result {
    match action {
      | "base" => self.log(Level::INFO, TARGET, &["message"]),
      | "otherLevel" => self.log(Level::DEBUG, TARGET, &["message"]),
      | "otherFields" => self.log(Level::INFO, TARGET, &["message", "key"]),
      | "otherTarget" => self.log(Level::INFO, OTHER_TARGET, &["message"]),
      | "longNames" => self.log(Level::INFO, &"t".repeat(MAX_SHAPE_BYTES), &["message"]),
      | "wantNever" => self.want(NEVER),
      | "wantSometimes" => self.want(SOMETIMES),
      | "wantAlways" => self.want(ALWAYS),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe(&self) -> Observed {
    Observed {
      used: self.used,
      seen: self.listener.seen.lock().unwrap_or_else(PoisonError::into_inner).unwrap_or(-1),
      asked: *self.listener.asked.lock().unwrap_or_else(PoisonError::into_inner),
      made: table().lock().unwrap_or_else(PoisonError::into_inner).len() - (MAX_CALLSITES - ROOM),
    }
  }
}

/// The first state of a walk in which the model and the table differ.
#[derive(Clone, Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Debug, Default)]
struct Watch {
  walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

#[derive(Debug)]
struct Watched {
  state: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

#[derive(Deserialize)]
struct ModelState {
  used: i64,
  seen: i64,
  asked: i64,
  made: Vec<IgnoredAny>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    let ModelState { used, seen, asked, made } = ModelState::deserialize(deserializer)?;
    Ok(Self { state: Observed { used, seen, asked, made: made.len() }, watch: None })
  }
}

impl PartialEq for Watched {
  /// Notes the first divergence of a walk and lets the replay go on with the
  /// next walk.
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let Some(watch) = &real.watch else { return model.state == real.state };
    let mut watch = watch.borrow_mut();
    if !watch.diverged && model.state != real.state {
      watch.diverged = true;
      let action = watch.action.clone();
      watch.found.push(Divergence { action, model: model.state.clone(), real: real.state.clone() });
    }
    true
  }
}

struct CallsiteDriver {
  replay: Option<Replay>,
  watch: Rc<RefCell<Watch>>,
}

impl State<CallsiteDriver> for Watched {
  fn from_driver(driver: &CallsiteDriver) -> Result<Self> {
    let state = driver.replay.as_ref().map_or(FRESH, Replay::observe);
    Ok(Self { state, watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for CallsiteDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if action.starts_with("init") || action.starts_with("start") {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      // The subscriber of the last walk goes before the new one comes, since
      // `tracing` joins what all living subscribers want.
      self.replay = None;
      self.replay = Some(Replay::new());
      return Ok(());
    }
    if watch.diverged {
      return Ok(());
    }
    drop(watch);
    self.replay.as_mut().ok_or_else(|| io::Error::other("a walk begins with its start"))?.apply(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CallsiteDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays every walk of the model from `init`. Returns the first divergence
/// of each walk that has one.
fn replay(init: &str) -> Vec<Divergence> {
  let _turn = own_table();
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = CallsiteDriver { replay: None, watch: Rc::clone(&watch) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some(String::from("replayStep")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  let watch = watch.take();
  assert!(watch.walks > 1, "{init} replayed {} walks", watch.walks);
  watch.found
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_tracing_callsites_match_quint_spec() {
  let found = replay("start");
  assert!(found.is_empty(), "the table left the model: {found:#?}");
}

/// How a broken model first leaves the table.
struct Mutant {
  init: &'static str,
  actions: &'static [&'static str],
  differs: fn(&Observed, &Observed) -> bool,
}

const SENDS: &[&str] = &["base", "otherLevel", "otherFields", "otherTarget"];

const MUTANTS: &[Mutant] = &[
  // A known shape gets a second callsite, or finds the table full of them.
  Mutant {
    init: "startMakeEachTime",
    actions: SENDS,
    differs: |model, real| real.used > 0 && model.used != real.used && model.made >= real.made,
  },
  // The event of one level goes out through the callsite of the other.
  Mutant {
    init: "startMixLevels",
    actions: &["base", "otherLevel"],
    differs: |model, real| model.used > 0 && model.used != real.used && model.made <= real.made,
  },
  // The model makes a third callsite, and the table answers with the fallback.
  Mutant {
    init: "startNoLimit",
    actions: SENDS,
    differs: |model, real| model.used == 3 && real.used == 0 && model.made == 3 && real.made == ROOM,
  },
  // The model makes a callsite for the long names.
  Mutant {
    init: "startLeakLong",
    actions: &["longNames"],
    differs: |model, real| model.used > 0 && real.used == 0 && model.made == real.made + 1,
  },
  // The model asks the subscriber again although it has said always or never.
  Mutant {
    init: "startStayUnasked",
    actions: SENDS,
    differs: |model, real| model.used == real.used && model.made == real.made && model.asked == real.asked + 1,
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_tracing_callsites_reject_each_mutant() {
  for Mutant { init, actions, differs } in MUTANTS {
    let found = replay(init);
    assert!(!found.is_empty(), "the table matched every walk of {init}");
    let other = found.iter().find(|one| !(actions.contains(&one.action.as_str()) && differs(&one.model, &one.real)));
    assert!(other.is_none(), "{init} left the table in a way that is not listed: {other:#?}");
  }
}
