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

//! Replays `specs/interface/substream_groupby_split_contract.qnt` over `GroupByStage` and `SplitStage`.

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  substream_probe::{Item, Observation, Stage, SubstreamProbe},
};

const SPEC: &str = "specs/interface/substream_groupby_split_contract.qnt";

struct Substreams(SubstreamProbe);

impl Default for Substreams {
  fn default() -> Self {
    Self(SubstreamProbe::new(Stage::GroupBy { recreation: false }))
  }
}

impl ReplayDriver for Substreams {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "ConfigureSplitEagerCancel" => self.0 = SubstreamProbe::new(Stage::SplitWhen),
      | "ConfigureSplitAfter" => self.0 = SubstreamProbe::new(Stage::SplitAfter),
      | "EnableRecreationMode" => self.0 = SubstreamProbe::new(Stage::GroupBy { recreation: true }),
      | "OpenSubstream" => self.0.open(),
      | "OpenSubstreamWithoutDemand" => self.0.open_without_demand(),
      | "DownstreamTakesWaiting" => self.0.take_waiting(),
      | "SplitRolloverToNextSubstream" => self.0.roll_over(),
      | "ResumeSkipOnError" => self.0.push(Item::Fail),
      | "HoldNextElementBackpressure" => self.0.hold(),
      | "ElementReachesItsSubstream" => self.0.deliver(),
      | "SubstreamPullDeliversPending" => self.0.pull_pending(),
      | "SubstreamCancel" => self.0.cancel_substream(),
      | "SubscriptionTimeout" => self.0.time_out(),
      | "LongWait" => self.0.wait_long(),
      | "OnUpstreamFinish" => self.0.complete_in(),
      | "OnMasterDownstreamCancel" => self.0.cancel_out(),
      | "OnUpstreamFailureAbort" => self.0.fail_in(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.observe())
  }
}

impl Driver for Substreams {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Substreams> for Observation {
  fn from_driver(driver: &Substreams) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn substream_groupby_split_replays_all_runs() {
  let runs = [
    ("groupByBudgetAndBackpressureTest", 9),
    ("groupByRecreationAndMasterCancelTest", 7),
    ("splitAfterRolloverBeyondMaxTest", 11),
    ("splitEagerCancelAndAbortTest", 4),
    ("groupByOverMaxFailsTest", 4),
    ("closedKeysCountAgainstTheBudgetTest", 6),
    ("upstreamFailureAbortsSubstreamsTest", 3),
    ("finishWaitsForTheFirstElementTest", 3),
    ("timeoutOfAnUnusedSubstreamTest", 7),
    ("cancelAfterTheTimeoutFreesTheStageTest", 5),
    ("timersAreIndependentTest", 6),
    ("waitingSubstreamHasNoTimerTest", 8),
    ("timeoutCompletesAFinishedStreamTest", 4),
    ("timeoutLeavesAnAbandonedStageTest", 5),
    ("timerOutlivesACancelledSubstreamTest", 4),
    ("oldTimerHitsARecreatedSubstreamTest", 9),
    ("recreatedSubstreamReplacesTheTimerTest", 6),
    ("forgottenFirstElementDelaysTheCompletionTest", 7),
    ("waitingSubstreamDoesNotKeepAnAbandonedStageTest", 7),
    ("finishedStreamClosesEachSubstreamTest", 6),
    ("cancelDropsTheHeldElementTest", 5),
    ("splitWhenSubstreamTimeoutTest", 7),
    ("splitAfterSubstreamTimeoutTest", 5),
    ("splitFailsAfterTheTimeoutTest", 5),
    ("doublePullTest", 7),
    ("elementReachesItsSubstreamTest", 7),
  ];
  replay_mbt(SPEC, &runs, Substreams::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn substream_groupby_split_rejects_broken_traces() {
  let mutants = [
    // What the stage did before the fix: nobody booked the timer.
    Mutant {
      name: "BugHandleHasNoTimer",
      run: "doublePullTest",
      edits: &[("timerAppended(timerCancelled(g, i), i)", "g")],
      violates: ("onlyAnUnusedHandleHasATimer", "openSubstream"),
      diverges: "doublePullTest step 1 OpenSubstream.booked: expected 0, got 1",
    },
    // What SplitStage did before #2576: no timer was booked for split substreams.
    Mutant {
      name: "BugSplitHasNoTimer",
      run: "splitOpenAndPullTest",
      edits: &[(
        "timerAppended(timerCancelled(g, i), i)",
        "if (g.opMode == 0) timerAppended(timerCancelled(g, i), i) else g",
      )],
      violates: ("onlyAnUnusedHandleHasATimer", "openSubstream"),
      diverges: "splitOpenAndPullTest step 2 OpenSubstream.booked: expected 0, got 1",
    },
    // The timeout frees the stage for the next substream. Pekko only times out the source.
    Mutant {
      name: "BugSplitTimeoutReleasesTheStage",
      run: "splitTimeoutWitnessTest",
      edits: &[(
        "if (g.opMode != 0) withSlot(rest, i, SUB_TIMED_OUT)",
        "if (g.opMode != 0) { ...withSlot(rest, i, SUB_CLOSED), keepGoing: false }",
      )],
      violates: ("splitTimeoutKeepsTheStage", "subscriptionTimeout"),
      diverges: "splitTimeoutWitnessTest step 3 SubscriptionTimeout.keepGoing: expected false, got true",
    },
    Mutant {
      name: "BugTimerSurvivesThePull",
      run: "doublePullTest",
      edits: &[(
        "val othersStart = hasJustStarted(g, 1 - i)\n    val open = timerCancelled(withSlot(g, i, SUB_ACTIVE), i)",
        "val othersStart = hasJustStarted(g, 1 - i)\n    val open = withSlot(g, i, SUB_ACTIVE)",
      )],
      violates: ("onlyAnUnusedHandleHasATimer", "substreamPullDeliversPending"),
      diverges: "doublePullTest step 3 SubstreamPullDeliversPending.booked: expected 2, got 1",
    },
    // The timeout does what a cancellation does. Pekko only forgets the substream.
    Mutant {
      name: "BugTimeoutDropsTheHeldElement",
      run: "cancelAfterTheTimeoutFreesTheStageTest",
      edits: &[("else forgot(rest, i)", "else pulledIfNeeded({ ...forgot(rest, i), nextElemOwner: -1 })")],
      violates: ("heldElementHasAnOwner", "subscriptionTimeout"),
      diverges:
        "cancelAfterTheTimeoutFreesTheStageTest step 3 SubscriptionTimeout.parentInPulled: expected true, got false",
    },
    Mutant {
      name: "BugBudgetIsOneTooLarge",
      run: "closedKeysCountAgainstTheBudgetTest",
      edits: &[("(active + closed) < maxSub", "(active + closed) <= maxSub")],
      violates: ("budgetNeverExceeded", "openSubstream"),
      diverges: "closedKeysCountAgainstTheBudgetTest step 5 OpenSubstream.booked: expected 3, got 0",
    },
    Mutant {
      name: "BugFinishDropsTheFirstElement",
      run: "finishWaitsForTheFirstElementTest",
      edits: &[(
        "if (activeCount(g) == 0 or (g.nextElemOwner == -1 and firstPushCount(g) == 0)) completed(g)",
        "if (true) completed(g)",
      )],
      violates: ("firstPushKeptAliveBeforeComplete", "onUpstreamFinish"),
      diverges: "finishWaitsForTheFirstElementTest step 2 OnUpstreamFinish.booked: expected 0, got 1",
    },
    Mutant {
      name: "BugAbortLeaksASubstream",
      run: "upstreamFailureAbortsSubstreamsTest",
      edits: &[(
        "goesTo(OnUpstreamFailureAbort, failed(s))",
        "goesTo(OnUpstreamFailureAbort, { ...failed(s), sub0: s.sub0 })",
      )],
      violates: ("abortDrainsAllSubstreams", "onUpstreamFailureAbort"),
      diverges: "upstreamFailureAbortsSubstreamsTest step 2 OnUpstreamFailureAbort.sub0: expected 1, got 0",
    },
    Mutant {
      name: "BugReentrantDoublePull",
      run: "doublePullTest",
      edits: &[(" and not(g.upstreamClosed) and not(g.parentInPulled)", " and not(g.upstreamClosed)")],
      violates: ("noReentrantDoublePull", "substreamCancel"),
      diverges: "doublePullTest step 6 SubstreamPullDeliversPending.parentPullOverlapCount: expected 1, got 0",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Substreams::default);
}
