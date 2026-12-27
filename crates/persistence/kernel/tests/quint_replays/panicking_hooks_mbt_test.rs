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

//! Replays `persistence_panicking_hooks_contract.qnt` on two persistent actors that share a recovery
//! limit of one, under a supervisor that resumes them (#3196).

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  recovery_limit_mbt_test::{Callback, World},
};

const SPEC: &str = "specs/interface/persistence_panicking_hooks_contract.qnt";

/// A variant of the sum type `Phase`, by its name.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Phase {
  tag: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Observed {
  phases: BTreeMap<i64, Phase>,
  failures: i64,
}

#[derive(Default)]
struct HooksDriver {
  world: Option<World>,
}

impl ReplayDriver for HooksDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      let mut world = World::with(1, Directive::Resume);
      world.start(1);
      world.start(2);
      self.world = Some(world);
      return Ok(());
    }
    let actor = pick(step, "actor");
    let world = self.world.as_mut().expect("initialized");
    match step.action_taken() {
      | "CompleteRecovery" => world.complete_recovery(actor),
      | "PanicInEvent" => {
        world.panic_in(actor, Callback::Event);
        if pick(step, "hookPanics") {
          world.panic_in(actor, Callback::RecoveryFailure);
        }
        world.replay_event(actor);
      },
      | "FailReplay" => {
        if pick(step, "hookPanics") {
          world.panic_in(actor, Callback::RecoveryFailure);
        }
        world.fail_recovery(actor);
      },
      | "PanicInReplaySuccess" => {
        world.panic_in(actor, Callback::ReplaySuccess);
        world.complete_recovery(actor);
      },
      | "PanicInRecoveryCompleted" => {
        world.panic_in(actor, Callback::RecoveryCompleted);
        world.complete_recovery(actor);
      },
      | "FailWrite" => {
        if pick(step, "hookPanics") {
          world.panic_in(actor, Callback::PersistFailure);
        }
        world.fail_write(actor);
      },
      | other => panic!("unknown action {other}"),
    }
    assert_eq!(world.uncalled(), [], "every callback has panicked");
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(Observed::default, |world| {
      let (phases, failures) = world.phases_and_failures();
      // The world has members that this contract does not start.
      let phases = phases.into_iter().filter(|(_, tag)| tag != "Idle").map(|(actor, tag)| (actor, Phase { tag }));
      Observed { phases: phases.collect(), failures }
    }))
  }
}

impl Driver for HooksDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<HooksDriver> for Observed {
  fn from_driver(driver: &HooksDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actors_settle_a_panic_of_each_hook() {
  let runs = [
    ("panicInEventStopsTheActorTest", 2),
    ("panicInEventAndRecoveryFailureStopsTheActorTest", 2),
    ("panicInRecoveryFailureStopsTheActorTest", 2),
    ("panicInReplaySuccessReturnsThePermitTest", 2),
    ("panicInRecoveryCompletedReturnsThePermitTest", 3),
    ("panicInPersistFailureStopsTheActorTest", 3),
  ];
  replay_mbt(SPEC, &runs, HooksDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actors_reject_each_broken_settlement() {
  let mutants = [
    Mutant {
      name: "BugPanickedEventIsSkipped",
      run: "panicInEventStopsTheActorTest",
      edits: &[(
        "    failedRecovery(s, actor, hookPanics)\n",
        "    broke(s, actor)\n",
      )],
      violates: ("brokenActorsStop", "panicInEvent"),
      diverges: "panicInEventStopsTheActorTest step 1 PanicInEvent.phases: expected {\"1\":{\"tag\":\"Recovering\"},\"2\":{\"tag\":\"Waiting\"}}, got {\"1\":{\"tag\":\"Stopped\"},\"2\":{\"tag\":\"Recovering\"}}",
    },
    Mutant {
      name: "BugPanickingRecoveryHookKeepsTheActor",
      run: "panicInRecoveryFailureStopsTheActorTest",
      edits: &[(
        "endRecovery(broke(s, actor), actor, Stopped, hookPanics)",
        "endRecovery(broke(s, actor), actor, if (hookPanics) Stranded else Stopped, hookPanics)",
      )],
      violates: ("brokenActorsStop", "failReplay"),
      diverges: "panicInRecoveryFailureStopsTheActorTest step 1 FailReplay.phases: expected {\"1\":{\"tag\":\"Stranded\"},\"2\":{\"tag\":\"Recovering\"}}, got {\"1\":{\"tag\":\"Stopped\"},\"2\":{\"tag\":\"Recovering\"}}",
    },
    Mutant {
      name: "BugPanickingRecoveryHookKeepsThePermit",
      run: "panicInRecoveryFailureStopsTheActorTest",
      edits: &[(
        "endRecovery(broke(s, actor), actor, Stopped, hookPanics)",
        "if (hookPanics) enter(broke(s, actor), actor, Stopped, true) else endRecovery(broke(s, actor), actor, Stopped, false)",
      )],
      violates: ("noPermitIsLost", "failReplay"),
      diverges: "panicInRecoveryFailureStopsTheActorTest step 1 FailReplay.phases: expected {\"1\":{\"tag\":\"Stopped\"},\"2\":{\"tag\":\"Waiting\"}}, got {\"1\":{\"tag\":\"Stopped\"},\"2\":{\"tag\":\"Recovering\"}}",
    },
    Mutant {
      name: "BugPanicInReplaySuccessKeepsThePermit",
      run: "panicInReplaySuccessReturnsThePermitTest",
      edits: &[(
        "endRecovery(s, actor, Stranded, true)",
        "enter(s, actor, Stranded, true)",
      )],
      violates: ("noPermitIsLost", "panicInReplaySuccess"),
      diverges: "panicInReplaySuccessReturnsThePermitTest step 1 PanicInReplaySuccess.phases: expected {\"1\":{\"tag\":\"Stranded\"},\"2\":{\"tag\":\"Waiting\"}}, got {\"1\":{\"tag\":\"Stranded\"},\"2\":{\"tag\":\"Recovering\"}}",
    },
    Mutant {
      name: "BugPanicInRecoveryCompletedKeepsThePermit",
      run: "panicInRecoveryCompletedReturnsThePermitTest",
      edits: &[(
        "endRecovery(s, actor, Running, true)",
        "enter(s, actor, Running, true)",
      )],
      violates: ("noPermitIsLost", "panicInRecoveryCompleted"),
      diverges: "panicInRecoveryCompletedReturnsThePermitTest step 1 PanicInRecoveryCompleted.phases: expected {\"1\":{\"tag\":\"Running\"},\"2\":{\"tag\":\"Waiting\"}}, got {\"1\":{\"tag\":\"Running\"},\"2\":{\"tag\":\"Recovering\"}}",
    },
    Mutant {
      name: "BugPanickingPersistHookKeepsTheActor",
      run: "panicInPersistFailureStopsTheActorTest",
      edits: &[(
        "enter(broke(s, actor), actor, Stopped, hookPanics)\n",
        "enter(broke(s, actor), actor, if (hookPanics) Running else Stopped, hookPanics)\n",
      )],
      violates: ("brokenActorsStop", "failWrite"),
      diverges: "panicInPersistFailureStopsTheActorTest step 2 FailWrite.phases: expected {\"1\":{\"tag\":\"Running\"},\"2\":{\"tag\":\"Recovering\"}}, got {\"1\":{\"tag\":\"Stopped\"},\"2\":{\"tag\":\"Recovering\"}}",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, HooksDriver::default);
}
