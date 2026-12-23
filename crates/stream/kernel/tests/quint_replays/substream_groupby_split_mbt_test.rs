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

//! Replays `specs/substream_groupby_split.qnt` over `GroupByStage` and `SplitStage`.

use quint_connect::{Config, Driver, Result as QuintResult, State, Step};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  substream_probe::{Item, Observation, Stage, SubstreamProbe},
};

const SPEC: &str = "specs/substream_groupby_split.qnt";

struct Substreams(SubstreamProbe);

impl Default for Substreams {
  fn default() -> Self {
    Self(SubstreamProbe::new(Stage::GroupBy { recreation: false }))
  }
}

impl Driver for Substreams {
  type State = Observation;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    match step.action_taken.as_str() {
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
      | "SubstreamPullDeliversPending" => self.0.pull_pending(),
      | "SubstreamCancel" => self.0.cancel_substream(),
      | "SubstreamHandleDropped" => self.0.drop_handle(),
      | "SubscriptionTimeout" => self.0.time_out(),
      | "LongWait" => self.0.wait_long(),
      | "OnUpstreamFinish" => self.0.complete_in(),
      | "OnMasterDownstreamCancel" => self.0.cancel_out(),
      | "OnUpstreamFailureAbort" => self.0.fail_in(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }
}

impl State<Substreams> for Observation {
  fn from_driver(driver: &Substreams) -> QuintResult<Self> {
    Ok(driver.0.observe())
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
    ("upstreamFailureAbortsSubstreamsTest", 3),
    ("finishWaitsForTheFirstElementTest", 3),
    ("timeoutOfAnUnusedSubstreamTest", 6),
    ("timersAreIndependentTest", 6),
    ("waitingSubstreamHasNoTimerTest", 8),
    ("timeoutCompletesAFinishedStreamTest", 4),
    ("timeoutCancelsAnAbandonedStageTest", 4),
    ("finishedStreamClosesEachSubstreamTest", 6),
    ("droppedHandleFreesTheStageTest", 5),
    ("doublePullTest", 5),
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
      edits: &[("if (g.opMode == 0) withTimers(g, g.timers.append(i)) else g", "g")],
      violates: ("onlyAnUnusedHandleHasATimer", "openSubstream"),
      diverges: "doublePullTest step 1 OpenSubstream.booked: expected 0, got 1",
    },
    Mutant {
      name: "BugTimerSurvivesThePull",
      run: "doublePullTest",
      edits: &[("...timerCancelled(withSlot(s, i, SUB_ACTIVE), i)", "...withSlot(s, i, SUB_ACTIVE)")],
      violates: ("onlyAnUnusedHandleHasATimer", "substreamPullDeliversPending"),
      diverges: "doublePullTest step 2 SubstreamPullDeliversPending.booked: expected 1, got 0",
    },
    // `onTimer` of Pekko, and a dropped handle, would leave the held element without an owner.
    Mutant {
      name: "BugHeldElementOutlivesItsSubstream",
      run: "droppedHandleFreesTheStageTest",
      edits: &[("nextElemOwner: if (g.nextElemOwner == i) -1 else g.nextElemOwner", "nextElemOwner: g.nextElemOwner")],
      violates: ("heldElemOwnerIsOpen", "subscriptionTimeout"),
      diverges: "droppedHandleFreesTheStageTest step 4 SubstreamHandleDropped.parentInPulled: expected false, got true",
    },
    Mutant {
      name: "BugBudgetIsOneTooLarge",
      run: "groupByOverMaxFailsTest",
      edits: &[("(active + closed) < maxSub", "(active + closed) <= maxSub")],
      violates: ("budgetNeverExceeded", "openSubstream"),
      diverges: "groupByOverMaxFailsTest step 3 OpenSubstream.booked: expected 3, got 0",
    },
    Mutant {
      name: "BugFinishDropsTheFirstElement",
      run: "finishWaitsForTheFirstElementTest",
      edits: &[("if (drained) completed(s) else {", "if (true) completed(s) else {")],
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
      edits: &[(" and not(s.upstreamClosed) and not(s.parentInPulled)", " and not(s.upstreamClosed)")],
      violates: ("noReentrantDoublePull", "substreamPullDeliversPending"),
      diverges: "doublePullTest step 4 SubstreamPullDeliversPending.parentPullOverlapCount: expected 1, got 0",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Substreams::default);
}
