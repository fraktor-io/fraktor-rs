// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `pending_read_drop_boundary.qnt` against real query streams.
//!
//! The plugin goes while the panic of its read still unwinds, so nothing but the guard of the plugin keeps
//! the process alive. Each replay runs in a child process, which aborts without that guard. Without the
//! guards of the stage the panic of the read fails the stage, and the replay differs in `errors`.

use std::{cell::RefCell, rc::Rc};

use fraktor_persistence_query::{
  CurrentPersistenceIdsQuery, DurableStateStoreQuery, EventsByPersistenceIdQuery, EventsByTagQuery, Offset,
  PersistenceId, PersistenceIdsQuery,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as Runner, RunConfig, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use super::stage::{in_a_child_process, Seen, Stage};

const SPEC: &str = "specs/boundary/pending_read_drop_boundary.qnt";
const SEED: &str = "0x4157";

/// The runs, each with its number of states.
const RUNS: [(&str, usize); 5] = [
  ("cancelEndsTheLastOwnerTest", 26),
  ("shutDownEndsTheLastOwnerTest", 26),
  ("journalOutlivesItsStreamsTest", 17),
  ("lateWakeTest", 7),
  ("noReadWithoutDemandTest", 4),
];

const WALKS: usize = 20;
const STEPS: usize = 15;

/// Each broken run with its last step, and the one field in which the real stream differs there: what the run
/// expects, and what the stream does.
const BROKEN: [(&str, &str, &str, &str); 8] = [
  ("mutantCancelAbortsTest", "4 Cancel", "others_run: false", "others_run: true"),
  ("mutantShutDownAbortsTest", "4 ShutDown", "others_run: false", "others_run: true"),
  ("mutantCancelReportsAnErrorTest", "3 Cancel", "errors: 1", "errors: 0"),
  ("mutantShutDownReportsAnErrorTest", "3 ShutDown", "errors: 1", "errors: 0"),
  ("mutantCancelKeepsThePluginTest", "4 Cancel", "plugins_dropped: 0", "plugins_dropped: 1"),
  ("mutantCancelKeepsTheReadTest", "3 Cancel", "reads_dropped: 0", "reads_dropped: 1"),
  ("mutantReleaseTakesThePluginTest", "3 Release", "plugins_dropped: 1", "plugins_dropped: 0"),
  ("mutantWakeDropsAgainTest", "4 Wake", "reads_dropped: 2", "reads_dropped: 1"),
];

/// The actions that a replay has taken, and the fields in which its last comparison differs.
#[derive(Debug, Default)]
struct Trail {
  taken: Vec<String>,
  differences: Vec<(String, String)>,
}

/// One side of a comparison. Only the one of the streams has a trail, and notes there how the two differ.
#[derive(Debug, Deserialize)]
#[serde(from = "Seen")]
struct Compared {
  seen: Seen,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl From<Seen> for Compared {
  fn from(seen: Seen) -> Self {
    Self { seen, trail: None }
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, streams) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let Some(trail) = &streams.trail {
      trail.borrow_mut().differences = differences(&model.seen, &streams.seen);
    }
    model.seen == streams.seen
  }
}

/// The fields in which the model and the streams differ.
fn differences(model: &Seen, streams: &Seen) -> Vec<(String, String)> {
  let fields = |seen: &Seen| format!("{seen:#?}").lines().map(|line| line.trim_matches([' ', ',']).into()).collect();
  let (model, streams): (Vec<String>, Vec<String>) = (fields(model), fields(streams));
  model.into_iter().zip(streams).filter(|(model, streams)| model != streams).collect()
}

/// A query, as the model names it.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Query {
  EventsOfAnEntity,
  EventsWithATag,
  ChangesOfStates,
  StoredNames,
  FollowedNames,
}

impl Query {
  fn open(self, stage: &mut Stage) {
    let name = || PersistenceId::new("a").expect("a name");
    match self {
      | Self::EventsOfAnEntity => stage.open(|journal| journal.events_by_persistence_id(name(), 0, 9)),
      | Self::EventsWithATag => stage.open(|journal| journal.events_by_tag("red".into(), Offset::NoOffset)),
      | Self::ChangesOfStates => stage.open(|journal| journal.changes("red", Offset::NoOffset)),
      | Self::StoredNames => stage.open(CurrentPersistenceIdsQuery::current_persistence_ids),
      | Self::FollowedNames => stage.open(PersistenceIdsQuery::persistence_ids),
    }
  }
}

/// Gives the inputs of the model to the test and its streams.
struct Queries {
  stage: Stage,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver for Queries {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  /// A broken version has the action of the sound one.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.trail.borrow_mut().taken.push(step.action_taken().into());
    match step.action_taken() {
      | "Init" => self.stage = Stage::new(),
      | "Open" => {
        let query = step.nondet_pick("query").expect("the step names its query");
        Query::deserialize(query.clone())?.open(&mut self.stage);
      },
      | "Demand" => self.stage.demand(),
      | "Release" => self.stage.release(),
      | "Cancel" => self.stage.cancel(),
      | "ShutDown" => self.stage.shut_down(),
      | "Wake" => self.stage.wake(),
      | "Renew" => self.stage.renew(),
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    Ok(Compared { seen: self.stage.seen(), trail: Some(self.trail.clone()) })
  }
}

impl Driver for Queries {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Queries> for Compared {
  fn from_driver(driver: &Queries) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// Lets `play` drive real streams, and returns their trail.
fn replay(play: impl FnOnce(Queries) -> QuintResult) -> (QuintResult, Trail) {
  let trail = Rc::default();
  let result = play(Queries { stage: Stage::new(), trail: Rc::clone(&trail) });
  let trail = trail.take();
  (result, trail)
}

fn replay_run(run: &str, mode: ReplayMode) -> (QuintResult, Trail) {
  let gen_config =
    TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() };
  let config = Runner { test_name: run.into(), gen_config };
  replay(|queries| match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, queries),
    | ReplayMode::Live => run_test(queries, config),
  })
}

fn replay_walks(mode: ReplayMode) -> (QuintResult, Trail) {
  let gen_config = RunConfig {
    spec: SPEC.into(),
    main: None,
    init: Some("init".into()),
    step: Some("step".into()),
    max_samples: Some(WALKS),
    max_steps: Some(STEPS),
    seed: SEED.into(),
  };
  let config = Runner { test_name: "step".into(), gen_config };
  replay(|queries| match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, queries),
    | ReplayMode::Live => run_test(queries, config),
  })
}

fn follows(mode: ReplayMode) {
  for (run, states) in RUNS {
    let (result, trail) = replay_run(run, mode);
    result.unwrap_or_else(|error| panic!("{run} {trail:?}: {error:#}"));
    assert_eq!(trail.taken.len(), states, "{run}");
  }
  let (result, trail) = replay_walks(mode);
  result.unwrap_or_else(|error| panic!("the walks {trail:?}: {error:#}"));
  assert_eq!(trail.taken.len(), WALKS * (STEPS + 1), "the walks");
  for action in ["Open", "Demand", "Release", "Cancel", "ShutDown", "Wake", "Renew"] {
    assert!(trail.taken.iter().any(|name| name == action), "no walk takes {action}");
  }
}

fn leaves_each_broken_run(mode: ReplayMode) {
  for (run, last_step, model, streams) in BROKEN {
    let (result, trail) = replay_run(run, mode);
    let error = result.expect_err(run);
    let last = trail.taken.last().map(|action| format!("{} {action}", trail.taken.len() - 1));
    assert_eq!(last.as_deref(), Some(last_step), "{run}: {error:#}");
    assert_eq!(trail.differences, [(model.into(), streams.into())], "{run}: {error:#}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pending_reads_go_like_the_model() {
  in_a_child_process("pending_page_drop::replay::pending_reads_go_like_the_model", || {
    follows(ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE"));
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pending_reads_leave_each_broken_model() {
  in_a_child_process("pending_page_drop::replay::pending_reads_leave_each_broken_model", || {
    leaves_each_broken_run(ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE"));
  });
}

#[test]
fn pending_reads_go_like_the_cached_runs() {
  in_a_child_process("pending_page_drop::replay::pending_reads_go_like_the_cached_runs", || {
    follows(ReplayMode::Cache);
  });
}

#[test]
fn pending_reads_leave_each_broken_cached_run() {
  in_a_child_process("pending_page_drop::replay::pending_reads_leave_each_broken_cached_run", || {
    leaves_each_broken_run(ReplayMode::Cache);
  });
}
