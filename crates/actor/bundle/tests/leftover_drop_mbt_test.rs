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

//! Replays `crates/actor/kernel/specs/boundary/classic_leftover_drop_boundary.qnt` against real
//! actors, systems and execution contexts (#3899).

mod support {
  mod leftover_stage;
  mod no_catcher_boundary;
  mod replay_trail;

  pub(super) use leftover_stage::{Order, Place, Stage};
  use no_catcher_boundary::NoCatcherBoundary;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Order, Place, Stage, Trail};

const SPEC: &str = "../kernel/specs/boundary/classic_leftover_drop_boundary.qnt";
const MAIN: &str = "classic_leftover_drop_boundary";
const SEED: &str = "0x3899";
const WALKS: (usize, usize) = (100, 8);
/// Enough walks for each place to come first in one of them.
const WALKS_OF_ANY_PLACE: (usize, usize) = (100, 3);
const WALKS_OF_ONE_PLACE: (usize, usize) = (5, 3);

/// Each place with the name of the field that counts its dropped values.
const DROPPED: [(Place, &str); 12] = [
  (Place::Mailbox, "droppedMailbox"),
  (Place::LoggerMailbox, "droppedLoggerMailbox"),
  (Place::Stash, "droppedStash"),
  (Place::Replies, "droppedReplies"),
  (Place::Watches, "droppedWatches"),
  (Place::Answers, "droppedAnswers"),
  (Place::Tasks, "droppedTasks"),
  (Place::ActorCallbacks, "droppedActorCallbacks"),
  (Place::SystemCallbacks, "droppedSystemCallbacks"),
  (Place::UncaughtCallbacks, "droppedUncaughtCallbacks"),
  (Place::Actors, "droppedActors"),
  (Place::Context, "droppedContext"),
];

/// The state of the model. Of a place in `gone` both values were dropped, and of one in
/// `cut_short` only the first.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  gone: BTreeSet<Place>,
  cut_short: BTreeSet<Place>,
  replies: usize,
  errors: usize,
  caller_panics: usize,
  told: BTreeSet<Place>,
  machines: usize,
  callbacks_run: usize,
  others_run: bool,
}

impl Model {
  fn dropped(&self, place: Place) -> usize {
    if place == Place::Answers {
      return self.replies;
    }
    2 * usize::from(self.gone.contains(&place)) + usize::from(self.cut_short.contains(&place))
  }
}

/// What the owners have shown so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  dropped: BTreeMap<Place, usize>,
  errors: usize,
  caller_panics: usize,
  told: BTreeSet<Place>,
  machines: usize,
  callbacks_run: usize,
  others_run: bool,
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    Self {
      dropped: DROPPED.into_iter().map(|(place, _)| (place, model.dropped(place))).collect(),
      errors: model.errors,
      caller_panics: model.caller_panics,
      told: model.told,
      machines: model.machines,
      callbacks_run: model.callbacks_run,
      others_run: model.others_run,
    }
  }
}

impl Observed {
  fn of(stage: &mut Stage) -> Self {
    let others_run = others_run(stage);
    Self {
      dropped: DROPPED.into_iter().map(|(place, _)| (place, stage.dropped(place))).collect(),
      errors: stage.errors(),
      caller_panics: stage.caller_panics(),
      told: stage.told(),
      machines: stage.machines(),
      callbacks_run: stage.callbacks_run(),
      others_run,
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let dropped = DROPPED.into_iter().map(|(place, name)| (name, self.dropped[&place].to_string()));
    dropped
      .chain([
        ("errors", self.errors.to_string()),
        ("callerPanics", self.caller_panics.to_string()),
        ("told", format!("{:?}", self.told)),
        ("machines", self.machines.to_string()),
        ("callbacksRun", self.callbacks_run.to_string()),
        ("othersRun", self.others_run.to_string()),
      ])
      .collect()
  }
}

/// Returns whether an actor beside the owners still answers.
fn others_run(stage: &mut Stage) -> bool {
  let pongs = stage.pongs();
  let parent: &ActorRef = &stage.parent;
  parent.tell(Order::Ping, parent.no_sender());
  stage.run();
  stage.pongs() == pongs + 1
}

/// The actions that a replay has taken, with the place of each end.
type Taken = BTreeSet<(&'static str, Option<Place>)>;

struct StageDriver {
  stage: Option<Stage>,
  observed: Option<Observed>,
  /// The place that got its values last.
  latest: Option<Place>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl StageDriver {
  fn stage(&mut self) -> &mut Stage {
    self.stage.as_mut().expect("the walk has started the system")
  }

  fn end(&mut self, place: Place) {
    self.stage().end(place);
    self.taken.borrow_mut().insert(("end", Some(place)));
  }

  fn act(&mut self, action: &str, step: &dyn StepView) -> QuintResult {
    match action {
      | "init" => self.stage = Some(Stage::new()),
      | "hold" | "holdFirst" => {
        let place: Place = picked(step, "place")?;
        self.latest = Some(place);
        self.stage().hold(place);
      },
      | "end" => self.end(picked(step, "place")?),
      | "answer" if picked::<bool>(step, "stops")? => self.end(Place::Answers),
      | "mutantFailedStopEndsMachine" => self.end(Place::Answers),
      | "answer" | "mutantStayLeavesReply" => {
        self.stage().answer();
        self.taken.borrow_mut().insert(("answer", None));
      },
      | "mutantPanicLeavesRest"
      | "mutantSecondPanicAborts"
      | "mutantTaskPanicReachesCaller"
      | "mutantReplyKeepsRestBack"
      | "mutantCallbackKeepsRestBack"
      | "mutantUncaughtPanicGoesOn"
      | "mutantMailboxPanicIsAnError" => {
        let place = self.latest.ok_or_else(|| io::Error::other("the mutant comes before every `hold`"))?;
        self.end(place);
      },
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

/// What the model has picked for `name`.
fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for StageDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.act(action, step)?;
    self.observed = Some(Observed::of(self.stage()));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StageDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StageDriver> for Compared<Observed> {
  fn from_driver(driver: &StageDriver) -> QuintResult<Self> {
    let observed = driver.observed.clone().expect("the walk has started the system");
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Taken) {
  let (trail, taken) = (Rc::default(), Rc::default());
  let driver =
    StageDriver { stage: None, observed: None, latest: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let taken = taken.borrow().clone();
  (differences, taken)
}

/// The end of the owner of each of `places`.
fn ends(places: impl IntoIterator<Item = Place>) -> Taken {
  places.into_iter().map(|place| ("end", Some(place))).collect()
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, taken) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the end of each owner follows {MAIN}.qnt");
  let mut every = ends(DROPPED.map(|(place, _)| place));
  every.insert(("answer", None));
  assert_eq!(taken, every, "the walks end every owner, and let the state machine answer");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

/// A broken model, the place that shows it, and the fields that differ.
type Mutant = (&'static str, Place, &'static [ExpectedDiff]);

const MUTANTS_OF_ONE_PLACE: [Mutant; 6] = [
  ("TaskPanicReachesCaller", Place::Tasks, &[("callerPanics", "1", "0")]),
  ("ReplyKeepsRestBack", Place::Replies, &[("errors", "1", "2")]),
  ("CallbackKeepsRestBack", Place::SystemCallbacks, &[("errors", "1", "2"), ("callbacksRun", "1", "2")]),
  ("UncaughtPanicGoesOn", Place::UncaughtCallbacks, &[("callbacksRun", "2", "1")]),
  (
    "FailedStopEndsMachine",
    Place::Answers,
    &[("errors", "0", "1"), ("told", "{Answers}", "{}"), ("machines", "1", "2")],
  ),
  ("MailboxPanicIsAnError", Place::Mailbox, &[("errors", "1", "0")]),
];

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// Every walk that leaves `mutant` leaves it right after it, in one of the ways of `found`.
fn rejects(mode: ReplayMode, mutant: &str, taken: &Taken, found: Ways<'_>) {
  let walks = if taken.len() == 1 { WALKS_OF_ONE_PLACE } else { WALKS_OF_ANY_PLACE };
  let (differences, ended) = replay(mode, &format!("mutantStep{mutant}"), walks);
  let action = format!("mutant{mutant}");
  let expected: Differences = found.iter().flat_map(|found| differences_after(&action, found)).collect();
  assert_eq!(differences, expected, "walks with mutant{mutant}");
  assert_eq!(&ended, taken, "the owners that end in walks with mutant{mutant}");
}

fn rejects_each_mutant(mode: ReplayMode) {
  let ending: Vec<_> = DROPPED.into_iter().filter(|(place, _)| *place != Place::Answers).collect();
  let every = ends(ending.iter().map(|(place, _)| *place));

  // Each walk ends one owner, and shows the fields of that owner alone.
  let left: Vec<_> = ending.iter().map(|(_, field)| [(*field, "1", "2")]).collect();
  rejects(mode, "PanicLeavesRest", &every, &left.iter().map(|found| &found[..]).collect::<Vec<_>>());

  let told: Vec<_> = ending.iter().map(|(place, _)| format!("{{{place:?}}}")).collect();
  let aborted: Vec<_> =
    told.iter().map(|told| [("told", "{}", told.as_str()), ("othersRun", "false", "true")]).collect();
  rejects(mode, "SecondPanicAborts", &every, &aborted.iter().map(|found| &found[..]).collect::<Vec<_>>());

  let answer = Taken::from([("answer", None)]);
  rejects(mode, "StayLeavesReply", &answer, &[&[("droppedAnswers", "1", "2")]]);

  for (mutant, place, expected) in MUTANTS_OF_ONE_PLACE {
    rejects(mode, mutant, &ends([place]), &[expected]);
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_leftover_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_leftover_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn classic_leftover_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn classic_leftover_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
