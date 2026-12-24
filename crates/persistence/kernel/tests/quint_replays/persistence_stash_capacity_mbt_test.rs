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

//! Replays the classic and typed defaults and bounds of the stash capacity (#2433, #2515, #2516).

use std::num::NonZeroU64;

use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_kernel::lifecycle::{PersistenceConfig, PersistenceOutcome, PersistentActor};
use fraktor_persistence_port::journal::WriterUuid;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_stash_capacity_contract.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Stash {
  configured: bool,
  unbounded: bool,
  stopped: bool,
  capacity: u64,
  stashed: u64,
  overflowed: u64,
}

/// An actor that has not recovered yet, so that it keeps every command.
#[derive(Default)]
struct Recovering {
  actor: Option<PersistentActor<u64>>,
  unbounded: bool,
  capacity: u64,
  overflowed: u64,
}

impl Recovering {
  fn configure(&mut self, config: PersistenceConfig) {
    self.unbounded = config.stash_capacity.is_none();
    self.capacity = config.stash_capacity.map_or(0, NonZeroU64::get);
    self.actor = Some(PersistentActor::new(config, WriterUuid::new("w1").expect("not empty")));
  }

  fn arrive(&mut self, commands: u64) {
    let actor = self.actor.as_mut().expect("a configured actor");
    for command in 0..commands {
      match actor.on_command(command) {
        | PersistenceOutcome::CommandStashed => {},
        | PersistenceOutcome::StashOverflow(returned) => {
          assert_eq!(returned, command, "the command that did not fit");
          self.overflowed += 1;
          if actor.phase() == EffectorPhase::Stopped {
            break;
          }
        },
        | other => panic!("not kept and not returned: {other:?}"),
      }
    }
  }
}

impl ReplayDriver for Recovering {
  type State = Stash;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "UseDefault" => self.configure(PersistenceConfig::typed("p1".into())),
      | "UseClassicDefault" => self.configure(PersistenceConfig::new("p1".into())),
      | "Choose" => {
        let mut config = PersistenceConfig::typed("p1".into());
        if let Ok(chosen) = NonZeroU64::try_from(pick::<u64>(step, "capacity")) {
          config.stash_capacity = Some(chosen);
          self.configure(config);
        }
      },
      | "ChooseClassic" => {
        let mut config = PersistenceConfig::new("p1".into());
        config.stash_capacity = PersistenceConfig::classic_stash_capacity(pick::<i64>(step, "capacity"));
        self.configure(config);
      },
      | "Arrive" => self.arrive(pick(step, "commands")),
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Stash {
      configured: self.actor.is_some(),
      unbounded: self.unbounded,
      stopped: self.actor.as_ref().is_some_and(|actor| actor.phase() == EffectorPhase::Stopped),
      capacity: self.capacity,
      stashed: self.actor.as_ref().map_or(0, |actor| actor.stashed_len() as u64),
      overflowed: self.overflowed,
    })
  }
}

impl Driver for Recovering {
  type State = Stash;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Recovering> for Stash {
  fn from_driver(driver: &Recovering) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stash_capacity_replays_all_runs() {
  replay_mbt(
    SPEC,
    &[
      ("defaultCapacityTest", 4),
      ("zeroIsRefusedTest", 5),
      ("classicDefaultUnboundedTest", 3),
      ("classicBoundedOverflowFailsTest", 4),
    ],
    Recovering::default,
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stash_capacity_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugOldDefault",
      run: "defaultCapacityTest",
      edits: &[("DEFAULT_CAPACITY = 4096", "DEFAULT_CAPACITY = 1024")],
      violates: ("defaultIsThatOfPekko", "useDefault"),
      diverges: "defaultCapacityTest step 1 UseDefault.capacity: expected 1024, got 4096",
    },
    Mutant {
      name: "BugZeroAccepted",
      run: "zeroIsRefusedTest",
      edits: &[
        ("configured' = (chosen > 0),", "configured' = true,"),
        ("    .then(choose(1))\n", ""),
      ],
      violates: ("zeroIsRefused", "choose"),
      diverges: "zeroIsRefusedTest step 1 Choose.configured: expected true, got false",
    },
    Mutant {
      name: "BugOverflowTooEarly",
      run: "zeroIsRefusedTest",
      edits: &[("val room = if (unbounded) commands else (capacity - stashed)", "val room = if (unbounded) commands else (capacity - stashed - 1)")],
      violates: ("onlyFullStashOverflows", "arrive"),
      diverges: "zeroIsRefusedTest step 3 Arrive.overflowed: expected 1, got 0",
    },
    Mutant {
      name: "BugClassicDefaultBounded",
      run: "classicDefaultUnboundedTest",
      edits: &[(
        "lastAction' = UseClassicDefault,\n    usesDefault' = false,\n    usesClassicDefault' = true,\n    configured' = true,\n    unbounded' = true,",
        "lastAction' = UseClassicDefault,\n    usesDefault' = false,\n    usesClassicDefault' = true,\n    configured' = true,\n    unbounded' = false,",
      )],
      violates: ("classicDefaultIsUnbounded", "useClassicDefault"),
      diverges: "classicDefaultUnboundedTest step 1 UseClassicDefault.unbounded: expected false, got true",
    },
    Mutant {
      name: "BugClassicOverflowKeepsRunning",
      run: "classicBoundedOverflowFailsTest",
      edits: &[(
        "stopped' = if (spilled > 0 and failOnOverflow) true else stopped,",
        "stopped' = stopped,",
      )],
      violates: ("classicOverflowStopsActor", "arrive"),
      diverges: "classicBoundedOverflowFailsTest step 3 Arrive.stopped: expected false, got true",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Recovering::default);
}
