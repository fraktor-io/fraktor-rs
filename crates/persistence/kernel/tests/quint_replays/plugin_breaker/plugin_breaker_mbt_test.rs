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

//! Replays `persistence_plugin_breaker_contract.qnt` on the real plugin actors (#2673).

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};

use super::{
  breaker_world::{Answer, BreakerWorld, Seen},
  scripted_plugin::Script,
};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_plugin_breaker_contract.qnt";

#[derive(Default)]
struct Calls {
  world: Option<BreakerWorld>,
  seen: Option<Seen>,
}

impl Calls {
  fn world(&mut self) -> &mut BreakerWorld {
    self.world.as_mut().expect("a run begins with its start")
  }
}

fn script(succeeds: bool) -> Script {
  if succeeds {
    Script::Succeed
  } else {
    Script::Fail
  }
}

impl ReplayDriver for Calls {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let seen = match step.action_taken() {
      | "Start" => {
        self.world = Some(BreakerWorld::new(pick(step, "plugin")));
        Seen { reached: 0, answer: Answer::Unanswered }
      },
      | "Call" => self.world().call(pick(step, "operation"), script(pick(step, "succeeds"))),
      | "FailInARow" => self.world().fail_in_a_row(pick(step, "operation"), pick(step, "count")),
      | "Hold" => self.world().call(pick(step, "operation"), Script::Hold),
      | "EndHeld" => self.world().end_held(pick(step, "succeeds")),
      | "Wait" => self.world().pass(pick(step, "seconds")),
      | other => panic!("unknown action {other}"),
    };
    self.seen = Some(seen);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen.expect("a run begins with its start"))
  }
}

impl Driver for Calls {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Calls> for Seen {
  fn from_driver(driver: &Calls) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_plugin_breakers_follow_the_model() {
  let runs = [
    ("journalTriesAgainAfterTheResetTimeoutTest", 5),
    ("journalLetsOneProbeThroughTest", 12),
    ("journalOpensAgainAfterAFailedProbeTest", 6),
    ("journalOpensAgainAfterAProbeTimesOutTest", 8),
    ("journalLateSuccessLeavesTheBreakerOpenTest", 6),
    ("storeRefusesEveryCallUntilItRecoversTest", 12),
    ("storeCountsTheCleanupOfAFailedSaveTest", 5),
    ("storeCleansUpAfterASaveTimesOutTest", 10),
  ];
  replay_mbt(SPEC, &runs, Calls::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_plugin_breakers_reject_each_broken_model() {
  let mutants = [
    Mutant {
      name: "BugOpenForever",
      run: "journalTriesAgainAfterTheResetTimeoutTest",
      edits: &[("if (left == seconds) HalfOpen else Open(left - seconds)", "Open(left - seconds)")],
      violates: ("opensForAWhile", "wait"),
      diverges: r#"journalTriesAgainAfterTheResetTimeoutTest step 4 Call.answer: expected {"tag":"FailedFast","value":0}, got {"tag":"Succeeded"}"#,
    },
    Mutant {
      name: "BugFailedProbeCloses",
      run: "journalOpensAgainAfterAFailedProbeTest",
      edits: &[("if (probe) Open(limits.resetTimeout)", "if (probe) Closed(0)")],
      violates: ("countsEveryFailure", "call"),
      diverges: r#"journalOpensAgainAfterAFailedProbeTest step 5 Call.answer: expected {"tag":"Succeeded"}, got {"tag":"FailedFast","value":30}"#,
    },
    Mutant {
      name: "BugEveryCallProbes",
      run: "journalLetsOneProbeThroughTest",
      edits: &[("if (breaker == HalfOpen) Probing else breaker", "breaker")],
      violates: ("oneProbe", "hold"),
      diverges: r#"journalLetsOneProbeThroughTest step 8 Call.answer: expected {"tag":"Succeeded"}, got {"tag":"FailedFast","value":0}"#,
    },
    Mutant {
      name: "BugCleanupPastTheBreaker",
      run: "storeCountsTheCleanupOfAFailedSaveTest",
      edits: &[("breaker: afterFailure(s.breaker, s.breaker == HalfOpen, limitsOf(s.plugin)),", "breaker: s.breaker,")],
      violates: ("countsEveryFailure", "call"),
      diverges: r#"storeCountsTheCleanupOfAFailedSaveTest step 3 Call.reached: expected 2, got 1"#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Calls::default);
}
