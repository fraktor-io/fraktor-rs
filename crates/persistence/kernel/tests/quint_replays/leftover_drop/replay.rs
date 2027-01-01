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

//! Replays `specs/boundary/classic_persistence_leftover_drop_boundary.qnt` against a real persistent
//! actor and real journals, in which every value panics as it is dropped (#3947).

use std::{
  cell::{RefCell, RefMut},
  collections::BTreeSet,
};

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{member::Role, notes::Meeting::Counted, place::Place, stage::Stage};
use crate::mbt_support_test::{
  assert_rejects_cached_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, run_mbt, Mutant, Walks,
};

const SPEC: &str = "specs/boundary/classic_persistence_leftover_drop_boundary.qnt";

/// The runs, each with its number of states.
const RUNS: &[(&str, usize)] = &[
  ("stopsWithValuesInEveryPlaceTest", 8),
  ("restartsAndStopsTest", 9),
  ("writeFailsWithValuesInEveryPlaceTest", 9),
  ("writeFailsBeforeItsHandlersTest", 3),
  ("journalsServeOnTest", 8),
  ("journalsOutliveTheActorTest", 6),
  ("refusedCallsAnswerTest", 6),
  ("rejectedWritesAnswerTest", 6),
  ("replaysThatEndEarlyAnswerTest", 4),
  ("deliveriesAndRequestsLetGoTest", 12),
];

const WALKS: Walks<'_> = Walks { edits: &[], step: "step", count: 60, steps: 9 };

/// Each walk also has its first state.
const STATES_OF_WALKS: usize = WALKS.count * (WALKS.steps + 1);

/// What the drops, the hooks, the journals and the watchers have shown so far. The fields have the
/// names of the model.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  gone: BTreeSet<Place>,
  cut_short: BTreeSet<Place>,
  served: BTreeSet<Place>,
  recoveries: usize,
  failure_hooks: usize,
  post_stops: usize,
  handled: usize,
  parent_told: usize,
  watcher_told: usize,
  errors: usize,
  others_run: bool,
}

impl Seen {
  fn of(mut stage: RefMut<'_, Stage>) -> Self {
    let others_run = stage.others_run();
    let notes = &stage.notes;
    let dropped = |counts: fn(usize, usize) -> bool| {
      Place::ALL.into_iter().filter(move |place| counts(notes.dropped(*place), place.values()))
    };
    Self {
      gone: dropped(|count, all| count == all).collect(),
      cut_short: dropped(|count, all| ![0, all].contains(&count)).collect(),
      served: notes.served(),
      recoveries: notes.recoveries(),
      failure_hooks: notes.failure_hooks(),
      post_stops: notes.post_stops(),
      handled: notes.handled(),
      parent_told: notes.parent_told(),
      watcher_told: notes.watcher_told(),
      errors: notes.errors(),
      others_run,
    }
  }
}

/// Gives the inputs of the model to an actor, its parent and its journals.
struct Persistence(RefCell<Stage>);

impl Default for Persistence {
  fn default() -> Self {
    Self(RefCell::new(Stage::new(Counted)))
  }
}

impl ReplayDriver for Persistence {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let stage = self.0.get_mut();
    match step.action_taken() {
      | "Init" => *stage = Stage::new(Counted),
      | "Hold" => stage.hold(pick(step, "place")),
      | "WantLateMessages" => stage.hold(Place::LateMessages),
      | "Restart" => stage.restart(),
      | "FailWrite" => stage.fail_write(),
      | "Stop" => stage.stop(Role::Keeper),
      | "Release" => stage.release(pick(step, "place")),
      | "Attempt" => stage.attempt(pick(step, "place")),
      | "Rest" => {},
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(Seen::of(self.0.borrow_mut()))
  }
}

impl Driver for Persistence {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Persistence> for Seen {
  fn from_driver(driver: &Persistence) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

/// A broken model whose call for `$place` leaves some of its values behind.
macro_rules! cut_short {
  ($place:literal, $run:literal, $step:literal) => {
    Mutant {
      name: concat!("BugCallCutsShort", $place),
      run: $run,
      edits: &[(
        "take(Attempt({ place: place }), attempted(state, place))",
        concat!(
          "take(Attempt({ place: place }), if (place != ",
          $place,
          ") attempted(state, place) else { ...state, used: state.used.union(Set(place)), ",
          "cutShort: state.cutShort.union(Set(place)), served: state.served.union(Set(place)) })",
        ),
      )],
      violates: ("everyValueGoesOnceNow", "attemptAny"),
      diverges: concat!($run, " step ", $step, r#" Attempt.cutShort: expected [{"tag":""#, $place, r#""}], got []"#),
    }
  };
}

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugQueueLeavesTheRest",
    run: "restartsAndStopsTest",
    edits: &[("gone: s.gone.union(left), postStops", "cutShort: s.cutShort.union(left), postStops")],
    violates: ("everyValueGoesOnceNow", "stop"),
    diverges: r#"restartsAndStopsTest step 5 Restart.cutShort: expected [{"tag":"Events"},{"tag":"AtomicEvents"},{"tag":"Deferred"},{"tag":"Deliveries"}], got []"#,
  },
  Mutant {
    name: "BugDeliveriesOutliveTheActor",
    run: "stopsWithValuesInEveryPlaceTest",
    edits: &[(
      "val left = s.held.exclude(JOURNAL_PLACES)",
      "val left = s.held.exclude(JOURNAL_PLACES.union(Set(Deliveries)))",
    )],
    violates: ("nothingOutlivesTheActorNow", "stop"),
    diverges: r#"stopsWithValuesInEveryPlaceTest step 7 Stop.gone: expected [{"tag":"Handlers"},{"tag":"Events"},{"tag":"AtomicEvents"},{"tag":"Deferred"},{"tag":"Commands"}], got [{"tag":"Handlers"},{"tag":"Events"},{"tag":"AtomicEvents"},{"tag":"Deferred"},{"tag":"Commands"},{"tag":"Deliveries"}]"#,
  },
  Mutant {
    name: "BugHandlerSkipsFailureHook",
    run: "writeFailsBeforeItsHandlersTest",
    edits: &[(
      "failureHooks: s.failureHooks + 1 }",
      "failureHooks: s.failureHooks + (if (Handlers.in(s.held)) 0 else 1) }",
    )],
    violates: ("failureHookRunsNow", "failWrite"),
    diverges: "writeFailsBeforeItsHandlersTest step 2 FailWrite.failureHooks: expected 0, got 1",
  },
  Mutant {
    name: "BugLateMessagesStay",
    run: "writeFailsWithValuesInEveryPlaceTest",
    edits: &[("if (s.wantsLateMessages) Set(LateMessages) else Set()", "Set()")],
    violates: ("failureHookRunsNow", "failWrite"),
    diverges: r#"writeFailsWithValuesInEveryPlaceTest step 8 FailWrite.gone: expected [{"tag":"Handlers"},{"tag":"Events"},{"tag":"AtomicEvents"},{"tag":"Deferred"},{"tag":"Commands"},{"tag":"Deliveries"}], got [{"tag":"Handlers"},{"tag":"Events"},{"tag":"AtomicEvents"},{"tag":"Deferred"},{"tag":"LateMessages"},{"tag":"Commands"},{"tag":"Deliveries"}]"#,
  },
  Mutant {
    name: "BugPanicEndsRestart",
    run: "restartsAndStopsTest",
    edits: &[("recoveries: s.recoveries + 1 }", "recoveries: s.recoveries + (if (s.held == Set()) 1 else 0) }")],
    violates: ("everyRestartRecoversNow", "restart"),
    diverges: "restartsAndStopsTest step 5 Restart.recoveries: expected 1, got 2",
  },
  Mutant {
    name: "BugPanicSkipsPostStop",
    run: "stopsWithValuesInEveryPlaceTest",
    edits: &[("postStops: s.postStops + 1 }", "postStops: s.postStops + (if (left == Set()) 1 else 0) }")],
    violates: ("postStopRunsOnceNow", "stop"),
    diverges: "stopsWithValuesInEveryPlaceTest step 7 Stop.postStops: expected 0, got 1",
  },
  Mutant {
    name: "BugHandlersOfFailedWriteRun",
    run: "writeFailsWithValuesInEveryPlaceTest",
    edits: &[("ended(hooked, Failed)", "{ ...ended(hooked, Failed), handled: s.handled + 1 }")],
    violates: ("noHandlerRunsNow", "failWrite"),
    diverges: "writeFailsWithValuesInEveryPlaceTest step 8 FailWrite.handled: expected 1, got 0",
  },
  Mutant {
    name: "BugPanicHidesTheEnd",
    run: "stopsWithValuesInEveryPlaceTest",
    edits: &[("parentTold: s.parentTold + 1,", "parentTold: s.parentTold + (if (left.gone == s.gone) 1 else 0),")],
    violates: ("endIsToldNow", "stop"),
    diverges: "stopsWithValuesInEveryPlaceTest step 7 Stop.parentTold: expected 0, got 1",
  },
  Mutant {
    name: "BugJournalServesNobody",
    run: "journalsOutliveTheActorTest",
    edits: &[(
      "held: s.held.exclude(Set(place)),\n    gone: s.gone.union(Set(place)),\n    served: s.served.union(Set(place)),",
      "held: s.held.exclude(Set(place)),\n    gone: s.gone.union(Set(place)),",
    )],
    violates: ("journalsGoOnNow", "releaseAny"),
    diverges: r#"journalsOutliveTheActorTest step 4 Release.served: expected [], got [{"tag":"Stored"}]"#,
  },
  Mutant {
    name: "BugJournalLeavesTheRest",
    run: "journalsServeOnTest",
    edits: &[(
      "held: s.held.exclude(Set(place)),\n    gone: s.gone.union(Set(place)),",
      "held: s.held.exclude(Set(place)),\n    cutShort: s.cutShort.union(Set(place)),",
    )],
    violates: ("everyValueGoesOnceNow", "releaseAny"),
    diverges: r#"journalsServeOnTest step 2 Release.cutShort: expected [{"tag":"Filtered"}], got []"#,
  },
  Mutant {
    name: "BugPanicIsPublished",
    run: "writeFailsWithValuesInEveryPlaceTest",
    edits: &[("{ ...left, phase: phase,", "{ ...left, errors: left.gone.exclude(s.gone).size(), phase: phase,")],
    violates: ("noPanicIsAnErrorNow", "stop"),
    diverges: "writeFailsWithValuesInEveryPlaceTest step 8 FailWrite.errors: expected 7, got 0",
  },
  Mutant {
    name: "BugSecondPanicAborts",
    run: "restartsAndStopsTest",
    edits: &[(
      "{ ...emptied(s), restarts: s.restarts + 1,",
      "{ ...emptied(s), othersRun: emptied(s).gone == s.gone, restarts: s.restarts + 1,",
    )],
    violates: ("systemGoesOnNow", "restart"),
    diverges: "restartsAndStopsTest step 5 Restart.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugCallGivesNoAnswer",
    run: "rejectedWritesAnswerTest",
    edits: &[(
      "used: s.used.union(Set(place)),\n    gone: s.gone.union(Set(place)),\n    served: s.served.union(Set(place)),",
      "used: s.used.union(Set(place)),\n    gone: s.gone.union(Set(place)),",
    )],
    violates: ("journalsGoOnNow", "attemptAny"),
    diverges: r#"rejectedWritesAnswerTest step 1 Attempt.served: expected [], got [{"tag":"FailedWriteAdapter"}]"#,
  },
  cut_short!("RefusedPersist", "refusedCallsAnswerTest", 1),
  cut_short!("RefusedPersistAll", "refusedCallsAnswerTest", 2),
  cut_short!("RefusedDefer", "refusedCallsAnswerTest", 3),
  cut_short!("FailedWriteAdapter", "rejectedWritesAnswerTest", 1),
  cut_short!("FailedSerializer", "rejectedWritesAnswerTest", 2),
  cut_short!("RejectedWrite", "rejectedWritesAnswerTest", 3),
  cut_short!("FailedReadAdapter", "replaysThatEndEarlyAnswerTest", 1),
  cut_short!("FailedFilter", "replaysThatEndEarlyAnswerTest", 2),
  cut_short!("RepairedFilter", "replaysThatEndEarlyAnswerTest", 3),
  cut_short!("DeferredRequest", "deliveriesAndRequestsLetGoTest", 1),
  cut_short!("MixedAtomicWrite", "deliveriesAndRequestsLetGoTest", 2),
  cut_short!("Redeliveries", "deliveriesAndRequestsLetGoTest", 3),
  cut_short!("TickWarnings", "deliveriesAndRequestsLetGoTest", 4),
  cut_short!("WarningMessage", "deliveriesAndRequestsLetGoTest", 5),
  cut_short!("Snapshot", "deliveriesAndRequestsLetGoTest", 6),
  cut_short!("ReplacedDeliveries", "deliveriesAndRequestsLetGoTest", 7),
  cut_short!("RepeatedDeliveryId", "deliveriesAndRequestsLetGoTest", 8),
  cut_short!("ConfirmedDelivery", "deliveriesAndRequestsLetGoTest", 9),
  cut_short!("ReusedDeliveryId", "deliveriesAndRequestsLetGoTest", 10),
  cut_short!("EndedStore", "deliveriesAndRequestsLetGoTest", 11),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn leftover_drops_follow_the_model() {
  replay_mbt(SPEC, RUNS, Persistence::default);
  assert_eq!(run_mbt(SPEC, &WALKS, Persistence::default()), Ok(STATES_OF_WALKS));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn leftover_drops_reject_each_broken_model() {
  assert_rejects_mutants(SPEC, MUTANTS, Persistence::default);
}

#[test]
fn leftover_drops_follow_the_cached_runs() {
  replay_cached_runs(SPEC, &[RUNS, &[(WALKS.step, STATES_OF_WALKS)]].concat(), Persistence::default);
}

#[test]
fn leftover_drops_reject_each_cached_mutant() {
  assert_rejects_cached_mutants(SPEC, MUTANTS, Persistence::default);
}
