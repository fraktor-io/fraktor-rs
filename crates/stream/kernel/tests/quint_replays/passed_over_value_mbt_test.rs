// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/passed_over_value_release_contract.qnt`: lets a real stage, port, or handle pass the values
//! of the user over, and compares what their destructors have done and what is heard behind them with every step of the
//! spec.

use std::collections::BTreeSet;

use fraktor_stream_kernel::kernel::{attributes::Attributes, dsl::Flow};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  buffer_owner::Line,
  marked_value::{Event, Journal, Marked, Meeting, Seats, Value},
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant,
  },
  passed_over_site::{reach, Deciding, End, Heard, Signal, Site, PLAIN},
};

const SPEC: &str = "specs/interface/passed_over_value_release_contract.qnt";
const CACHE: &str = "passed_over_value_release_contract";

const RUNS: &[(&str, usize)] = &[
  ("anAnswerOfMapAsyncPassesItsFutureTest", 26),
  ("anUnorderedAnswerPassesItsFutureTest", 22),
  ("anAnswerOfAPartitionPassesItsFutureAndItsKeyTest", 25),
  #[cfg(feature = "blocking-api")]
  ("aReplyThatIsNoAnswerPassesTest", 12),
  ("anAnswerOfASourcePassesItsFutureTest", 8),
  ("aMessageToASourcePassesTest", 12),
  ("aMessageThatIsAcknowledgedPassesTest", 8),
  ("aReplyThatIsNoAcknowledgementPassesTest", 4),
  ("aHubPassesAnElementWithoutAConsumerTest", 12),
  ("aGroupPassesItsKeyTest", 13),
  ("aSwitchPassesAnElementThatWaitsTest", 4),
  ("aZipPassesItsLatestElementTest", 4),
  ("aLateCompletionPassesItsValueTest", 16),
  ("aCancelledQueuePassesTheCauseTest", 4),
  ("aPullThatNobodyWaitsForPassesTheElementTest", 4),
  ("anEventForAStoppedStagePassesTest", 12),
  ("aPortPassesTheElementOfItsSlotTest", 24),
  ("aSubstreamPassesARefusedElementTest", 4),
  ("aStageActorPassesItsOldBehaviourTest", 8),
  ("aBatchPassesWhatItSkipsTest", 20),
  ("anExpansionPassesItsIteratorTest", 29),
  ("anAdjacentGroupPassesItsKeyTest", 19),
  ("aConcatenationPassesItsIteratorTest", 22),
  ("anAggregationPassesItsErrorTest", 8),
  ("aFunctionBehindAStagePassesItsErrorTest", 17),
  ("aSourcePassesItsIteratorTest", 25),
  ("aRecoveryPassesTheFailureAndItsSourceTest", 17),
  ("aFlowWithContextPassesAPairTest", 36),
  ("aSplitPassesItsElementTest", 25),
  ("aFunctionPassesItsErrorTest", 20),
  ("aFunctionPassesItsErrorAndItsElementTest", 40),
  ("aJunctionPassesItsErrorTest", 13),
  ("aResourcePassesTheErrorOfItsReadTest", 8),
  ("aRefusedElementPassesTest", 12),
  ("aDeciderThatFailsPassesTheErrorTest", 96),
  ("aDeciderThatFailsPassesTheErrorAndAnElementTest", 105),
  ("aDeciderThatFailsPassesThreeValuesTest", 24),
  ("onePanicKeepsNoQuietValueTest", 6),
  ("aQuietValueGoesWithoutAPanicTest", 4),
];

const RELEASED: &str = "      released: s.seen.released.union(Set(value)),\n";
const PANICKED: &str = "      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,\n";
const NOT_MET: &str = "      met: 0,\n";
const SIGNAL: &str = "      signal: nextSignal(s.site, s.undecided),\n";

const MUTANTS: &[Mutant<'_>] = &[
  // What `batch` did before #3975: the element and the error were dropped at the end of one block.
  Mutant {
    name: "BugTheValuesGoInOneStep",
    run: "aBatchPassesWhatItSkipsTest",
    edits: &[(NOT_MET, "      met: if (panics and s.seen.panicked != Set()) s.seen.met + 1 else s.seen.met,\n")],
    violates: ("noTwoPanicsMeet", "releasePanics"),
    diverges: "aBatchPassesWhatItSkipsTest step 3 ReleasePanics.met: expected 1, got 0",
  },
  Mutant {
    name: "BugTheFirstPanicStopsTheRelease",
    run: "onePanicKeepsNoQuietValueTest",
    edits: &[(RELEASED, "      released: if (panics or s.seen.panicked == Set()) s.seen.released.union(Set(value)) else s.seen.released,\n")],
    violates: ("aPanicKeepsNoOtherValue", "release"),
    diverges: r#"onePanicKeepsNoQuietValueTest step 3 Release.released: expected [{"tag":"Second"}], got [{"tag":"First"},{"tag":"Second"}]"#,
  },
  Mutant {
    name: "BugAPanicOfADestructorIsLost",
    run: "aSplitPassesItsElementTest",
    edits: &[(PANICKED, "      panicked: if (panics) s.seen.panicked else s.seen.panicked,\n")],
    violates: ("onlyBrittleValuesPanic", "releasePanics"),
    diverges: r#"aSplitPassesItsElementTest step 2 ReleasePanics.panicked: expected [], got [{"tag":"First"}]"#,
  },
  // What each of these did before #3975: the panic left the handler or the call.
  Mutant {
    name: "BugAPanicOfAFutureTakesThePlaceOfItsAnswer",
    run: "anAnswerOfMapAsyncPassesItsFutureTest",
    edits: &[(SIGNAL, "      signal: if (s.site == MapAsyncAnswers and s.seen.panicked != Set()) Panic else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"anAnswerOfMapAsyncPassesItsFutureTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugAPanicOfAnUnorderedFutureTakesThePlaceOfItsAnswer",
    run: "anUnorderedAnswerPassesItsFutureTest",
    edits: &[(SIGNAL, "      signal: if (s.site == UnorderedAnswers and s.seen.panicked != Set()) Panic else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"anUnorderedAnswerPassesItsFutureTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugAPanicOfAMessageTakesThePlaceOfItsElement",
    run: "aMessageToASourcePassesTest",
    edits: &[(SIGNAL, "      signal: if (s.site == ActorGives and s.seen.panicked != Set()) Panic else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aMessageToASourcePassesTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugAPanicOfALateFailureLeavesTheQueue",
    run: "aLateCompletionPassesItsValueTest",
    edits: &[(SIGNAL, "      signal: if (s.site == QueueFailsTwice and s.seen.panicked != Set()) Panic else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aLateCompletionPassesItsValueTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Answer"}"#,
  },
  Mutant {
    name: "BugAPanicOfTheCauseFailsTheQueue",
    run: "aCancelledQueuePassesTheCauseTest",
    edits: &[(SIGNAL, "      signal: if (s.site == QueueSourceLeft and s.seen.panicked != Set()) Panic else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aCancelledQueuePassesTheCauseTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Answer"}"#,
  },
  Mutant {
    name: "BugAPanicOfAForgottenElementKeepsTheDemand",
    run: "aPullThatNobodyWaitsForPassesTheElementTest",
    edits: &[(SIGNAL, "      signal: if (s.site == QueueSinkForgotten and s.seen.panicked != Set()) Unheard else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aPullThatNobodyWaitsForPassesTheElementTest step 3 Finish.signal: expected {"tag":"Unheard"}, got {"tag":"Demand"}"#,
  },
  Mutant {
    name: "BugAPanicOfAnUngrabbedElementKeepsTheDemand",
    run: "aPortPassesTheElementOfItsSlotTest",
    edits: &[(SIGNAL, "      signal: if (s.site == UngrabbedPull and s.seen.panicked != Set()) Unheard else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aPortPassesTheElementOfItsSlotTest step 3 Finish.signal: expected {"tag":"Unheard"}, got {"tag":"Demand"}"#,
  },
  Mutant {
    name: "BugAPanicOfAnUngrabbedElementKeepsTheCancellation",
    run: "aPortPassesTheElementOfItsSlotTest",
    edits: &[(SIGNAL, "      signal: if (s.site == UngrabbedCancel and s.seen.panicked != Set()) Unheard else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aPortPassesTheElementOfItsSlotTest step 7 Finish.signal: expected {"tag":"Unheard"}, got {"tag":"Cancellation"}"#,
  },
  // What `filter` and its neighbours did before #4057: the error was dropped behind the demand, in the handler.
  Mutant {
    name: "BugAPanicOfAResumedErrorFailsTheStage",
    run: "aFunctionPassesItsErrorAndItsElementTest",
    edits: &[(SIGNAL, "      signal: if (s.site == FilterSkips and s.seen.panicked != Set()) Failure else nextSignal(s.site, s.undecided),\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aFunctionPassesItsErrorAndItsElementTest step 4 Finish.signal: expected {"tag":"Failure"}, got {"tag":"Demand"}"#,
  },
  // And when the decider failed: its panic unwound over the error.
  Mutant {
    name: "BugTheDeciderPanicsOverTheError",
    run: "aDeciderThatFailsPassesTheErrorTest",
    edits: &[(NOT_MET, "      met: if (panics and s.undecided) s.seen.met + 1 else s.seen.met,\n")],
    violates: ("noTwoPanicsMeet", "releasePanics"),
    diverges: "aDeciderThatFailsPassesTheErrorTest step 2 ReleasePanics.met: expected 1, got 0",
  },
];

/// The part of the state of the spec that the replay reads from the values and from the neighbours of the site.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  released: BTreeSet<Value>,
  panicked: BTreeSet<Value>,
  signal: Signal,
  met: usize,
}

type Reach = fn(Site, Deciding, &Seats, &Journal) -> End;

/// A site with its values.
struct PassingOver {
  reach: Reach,
  /// Keeps the values that the site does not use.
  seats: Option<Seats>,
  end: Option<End>,
  journal: Journal,
  /// What was heard, and what the destructors had done by then.
  heard: Option<Heard>,
  /// The releases that the spec has taken since. Before and behind them everything counts.
  taken: Option<BTreeSet<Value>>,
  signal: Signal,
}

impl PassingOver {
  fn new(reach: Reach) -> Self {
    Self {
      reach,
      seats: None,
      end: None,
      journal: Journal::default(),
      heard: None,
      taken: None,
      signal: Signal::default(),
    }
  }

  fn take(&mut self, value: Value) {
    self.taken.as_mut().expect("the site has passed its values over").insert(value);
  }
}

impl ReplayDriver for PassingOver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => {
        *self = Self::new(self.reach);
        let seats = Seats::new(Marked::three(&pick(step, "brittle"), Meeting::Counted, &self.journal));
        let deciding = if pick(step, "undecided") { Deciding::Fails } else { Deciding::Answers };
        self.end = Some((self.reach)(pick(step, "site"), deciding, &seats, &self.journal));
        self.seats = Some(seats);
      },
      | "PassOver" => {
        let end = self.end.take().expect("a site passes its values over once");
        self.heard = Some(end());
        self.taken = Some(BTreeSet::new());
      },
      | "Release" | "ReleasePanics" => self.take(pick(step, "value")),
      | "Finish" => {
        self.signal = self.heard.as_ref().expect("the site has passed its values over").signal;
        self.taken = None;
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let mut seen = Seen { signal: self.signal, ..Seen::default() };
    let events = self.heard.as_ref().map_or_else(|| self.journal.events(), |heard| heard.events.clone());
    for event in events {
      if let Event::Released { value, panicked, met } = event {
        seen.met += usize::from(met);
        if self.taken.as_ref().is_none_or(|taken| taken.contains(&value)) {
          seen.released.insert(value);
          seen.panicked.extend(panicked.then_some(value));
        }
      }
    }
    Ok(seen)
  }
}

impl Driver for PassingOver {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<PassingOver> for Seen {
  fn from_driver(driver: &PassingOver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// The first action brings the site of the run to its values.
fn nothing_held() -> PassingOver {
  PassingOver::new(reach)
}

/// A broken site: a stage that drops the value in its handler as any other one, ahead of the element.
fn drops_plainly(_: Site, _: Deciding, seats: &Seats, journal: &Journal) -> End {
  let seats = seats.clone();
  let flow = Flow::from_function(move |number| {
    drop(seats.take(0));
    number
  });
  let line = Line::asking(journal, flow, Attributes::none());
  Box::new(move || line.hear_behind(PLAIN))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn passed_over_value_release_replays_the_runs() {
  replay_mbt(SPEC, RUNS, nothing_held);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn passed_over_value_release_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, nothing_held);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn passed_over_value_release_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, nothing_held);
}

/// The mutants from the cached traces, which need no quint either.
#[test]
fn passed_over_value_release_rejects_the_cached_mutants() {
  let divergences: Vec<_> = MUTANTS
    .iter()
    .map(|mutant| (mutant.name, mutant.diverges.split_once(' ').expect("the run and its divergence").1))
    .collect();
  assert_rejects_cached_run_mutants("passed_over_value_release_contract/mutant", &divergences, nothing_held);
}

/// The replay hears the panic of a stage that lets it out, and nothing of it if no destructor panics.
#[test]
fn passed_over_value_release_rejects_a_stage_that_lets_the_panic_out() {
  let divergences = [(
    "anAnswerOfMapAsyncPassesItsFutureTest",
    r#"step 3 Finish.signal: expected {"tag":"Element"}, got {"tag":"Panic"}"#,
  )];
  assert_rejects_cached_run_mutants(CACHE, &divergences, || PassingOver::new(drops_plainly));
  replay_cached_runs(CACHE, &[("aQuietValueGoesWithoutAPanicTest", 4)], || PassingOver::new(drops_plainly));
}
