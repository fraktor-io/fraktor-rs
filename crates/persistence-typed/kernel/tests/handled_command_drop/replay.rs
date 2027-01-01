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

//! Replays `specs/boundary/handled_command_drop_boundary.qnt` against real persistent actors, each in a
//! child process (#4039).

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};

use super::child_process_test::handle_in_a_child;
use super::stage::{Case, Shown};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, ReplayDriver};

const SPEC: &str = "specs/boundary/handled_command_drop_boundary.qnt";

/// The runs, each with its number of states. Together they have every case.
const RUNS: [(&str, usize); 10] = [
  ("actorGoesOnBehindWriteTest", 5),
  ("actorGoesOnBehindOtherWriteTest", 5),
  ("actorGoesOnBehindRecoveryTest", 5),
  ("parentHearsOfRefusalTest", 5),
  ("parentHearsOfCrashOfAdapterTest", 5),
  ("parentHearsOfCrashOfHandlerTest", 5),
  ("parentHearsOfCrashOfCallbackTest", 13),
  ("actorGoesOnBehindUnhandledCommandTest", 5),
  ("actorGoesOnBehindDiscardedCommandTest", 5),
  ("parentHearsOfFullStashTest", 9),
];

/// What the actor of the last step has shown.
struct Commands(Shown);

impl Default for Commands {
  fn default() -> Self {
    Self(Shown::NOTHING)
  }
}

impl ItfReplayDriver for Commands {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0 = match step.action_taken() {
      | "Init" => Shown::NOTHING,
      | "Handle" => handle_in_a_child(Case {
        kind: pick(step, "kind"),
        end: pick(step, "end"),
        drops_panic: pick(step, "dropsPanic"),
      }),
      | action => panic!("unknown action {action}"),
    };
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Shown> {
    Ok(self.0)
  }
}

impl Driver for Commands {
  type State = Shown;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Commands {}

impl State<Commands> for Shown {
  fn from_driver(driver: &Commands) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

const MUTANTS: [Mutant<'static>; 6] = [
  Mutant {
    name: "BugPanicBehindCallbackEndsProcess",
    run: "parentHearsOfCrashOfCallbackTest",
    edits: &[(
      "c.end == Undated) failed(s, c, Crash) else s",
      "c.end == Undated) { ...failed(s, c, Crash), processRuns: not(c.dropsPanic) } else s",
    )],
    violates: ("processGoesOnNow", "handleAny"),
    diverges: "parentHearsOfCrashOfCallbackTest step 2 Handle.processRuns: expected false, got true",
  },
  Mutant {
    name: "BugPanicEndsProcess",
    run: "parentHearsOfRefusalTest",
    edits: &[(
      "{ ...s, commandsLeft: 1 }",
      "{ ...s, commandsLeft: 1, processRuns: not(c.dropsPanic) }",
    )],
    violates: ("processGoesOnNow", "handleAny"),
    diverges: "parentHearsOfRefusalTest step 2 Handle.processRuns: expected false, got true",
  },
  Mutant {
    name: "BugPanicHidesFailure",
    run: "parentHearsOfCrashOfHandlerTest",
    edits: &[("{ ...s, told: cause }", "{ ...s, told: if (c.dropsPanic) Other else cause }")],
    violates: ("parentHearsOfFailureNow", "handleAny"),
    diverges: r#"parentHearsOfCrashOfHandlerTest step 2 Handle.told: expected {"tag":"Other"}, got {"tag":"Crash"}"#,
  },
  Mutant {
    name: "BugPanicFailsActor",
    run: "actorGoesOnBehindWriteTest",
    edits: &[(
      "| Refused => failed(s, c, Refusal)\n    | _ => s",
      "| Refused => failed(s, c, Refusal)\n    | _ => if (c.dropsPanic and c.end == Written) failed(s, c, Other) else s",
    )],
    violates: ("parentHearsOfFailureNow", "handleAny"),
    diverges: "actorGoesOnBehindWriteTest step 2 Handle.followers: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicLosesNextCommand",
    run: "actorGoesOnBehindRecoveryTest",
    edits: &[("if (s.told == Nothing) 1 else 0", "if (s.told == Nothing and not(c.dropsPanic)) 1 else 0")],
    violates: ("nextCommandIsHandledNow", "handleAny"),
    diverges: "actorGoesOnBehindRecoveryTest step 2 Handle.followers: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicLeavesCommand",
    run: "actorGoesOnBehindUnhandledCommandTest",
    edits: &[(
      "{ ...s, commandsLeft: 1 }",
      "{ ...s, commandsLeft: if (c.dropsPanic) 2 else 1 }",
    )],
    violates: ("noCommandStaysNow", "handleAny"),
    diverges: "actorGoesOnBehindUnhandledCommandTest step 2 Handle.commandsLeft: expected 1, got 0",
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn handled_commands_follow_the_spec() {
  replay_mbt(SPEC, &RUNS, Commands::default);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn handled_commands_reject_broken_specs() {
  assert_rejects_mutants(SPEC, &MUTANTS, Commands::default);
}
