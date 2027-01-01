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

//! Replays the owners of `persistence_plugin_drop_boundary.qnt` that the test kit has (#3974): real results
//! of commands and real processing policies.
//!
//! The kernel replays the plugins of the same model, and the persistence bundle its overrides. This suite
//! already drives the test kit.

use fraktor_persistence_testkit::{
  kit::PersistenceTestKit,
  state_kit::{CommandResult, CommandResultWithReply},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use super::stage::{policies, result, result_with_reply, watch, Command, Drops, Held};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_cached, replay_mbt, Mutant, ReplayDriver};

const SPEC: &str = "../../persistence/kernel/specs/boundary/persistence_plugin_drop_boundary.qnt";

/// The runs of the test kit, each with its number of states.
const RUNS: [(&str, usize); 3] = [("resultEndsTest", 3), ("resultWithReplyEndsTest", 3), ("policiesEndTest", 3)];

/// An owner of the model.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Kind {
  CommandResult,
  CommandResultWithReply,
  PolicyStack,
}

/// What the test holds.
enum Owner {
  Result(CommandResult<Command, Held>),
  ResultWithReply(CommandResultWithReply<Command, Held, Held>),
  /// The policies belong to the journal of the system, which the second part keeps.
  Policies(Box<(PersistenceTestKit, ActorTestKit)>),
}

impl Owner {
  fn new(kind: Kind) -> Self {
    match kind {
      | Kind::CommandResult => Self::Result(result()),
      | Kind::CommandResultWithReply => Self::ResultWithReply(result_with_reply()),
      | Kind::PolicyStack => Self::Policies(Box::new(policies())),
    }
  }

  fn let_go(self) -> Drops {
    match self {
      | Self::Result(result) => watch(|| drop(result)),
      | Self::ResultWithReply(result) => watch(|| drop(result)),
      | Self::Policies(journal) => watch(|| journal.0.reset_policy()),
    }
  }
}

/// What the drops have shown so far. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Seen {
  released: usize,
  escaped: bool,
}

/// The owner that the test holds.
#[derive(Default)]
struct User {
  owner: Option<Owner>,
  seen: Seen,
}

impl ItfReplayDriver for User {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Hold" => self.owner = Some(Owner::new(pick(step, "owner"))),
      | "LetGo" => {
        let drops = self.owner.take().expect("the test holds an owner").let_go();
        self.seen.released += drops.values;
        self.seen.escaped |= drops.escaped;
      },
      | "Rest" => {},
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(self.seen)
  }
}

impl Driver for User {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for User {}

impl State<User> for Seen {
  fn from_driver(driver: &User) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

/// The drop of `$owner` lets a panic out, which is what it did before the fix.
macro_rules! reverted {
  ($owner:literal, $run:literal) => {
    Mutant {
      name: concat!("Bug", $owner, "LetsAPanicOut"),
      run: $run,
      edits: &[(
        "released: valuesOf(owner), escaped: false }",
        concat!("released: valuesOf(owner), escaped: owner == ", $owner, " }"),
      )],
      violates: ("panicStaysInsideNow", "letGo"),
      diverges: concat!($run, " step 2 LetGo.escaped: expected true, got false"),
    }
  };
}

const MUTANTS: [Mutant<'static>; 5] = [
  reverted!("CommandResult", "resultEndsTest"),
  reverted!("CommandResultWithReply", "resultWithReplyEndsTest"),
  reverted!("PolicyStack", "policiesEndTest"),
  Mutant {
    name: "BugReplyStays",
    run: "resultWithReplyEndsTest",
    edits: &[(
      "released: valuesOf(owner), escaped",
      "released: if (owner == CommandResultWithReply) valuesOf(CommandResult) else valuesOf(owner), escaped",
    )],
    violates: ("ownerLeavesNothingNow", "letGo"),
    diverges: "resultWithReplyEndsTest step 2 LetGo.released: expected 2, got 3",
  },
  Mutant {
    name: "BugLowerPoliciesStay",
    run: "policiesEndTest",
    edits: &[(
      "released: valuesOf(owner), escaped",
      "released: if (owner == PolicyStack) 1 else valuesOf(owner), escaped",
    )],
    violates: ("ownerLeavesNothingNow", "letGo"),
    diverges: "policiesEndTest step 2 LetGo.released: expected 1, got 3",
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn results_and_policies_follow_the_model() {
  replay_mbt(SPEC, &RUNS, User::default);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn results_and_policies_reject_each_broken_model() {
  assert_rejects_mutants(SPEC, &MUTANTS, User::default);
}

/// The registered traces, which need no Quint.
#[test]
fn results_and_policies_follow_the_cached_runs() {
  for (run, states) in RUNS {
    assert_eq!(replay_cached(SPEC, run, User::default()), Ok(states), "{run}");
  }
}

#[test]
fn results_and_policies_reject_each_cached_mutant() {
  for Mutant { name, run, diverges, .. } in MUTANTS {
    let divergence = diverges.strip_prefix(run).expect("the divergence starts with the run");
    let rejected = replay_cached(SPEC, &format!("mutant/{name}"), User::default());
    assert_eq!(rejected, Err(format!("mutant/{name}{divergence}")), "{name}");
  }
}
