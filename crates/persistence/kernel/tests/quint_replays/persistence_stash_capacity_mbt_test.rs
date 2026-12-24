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

//! Replays the default and the bounds of the stash capacity (#2433, #2515).

use fraktor_persistence_kernel::lifecycle::{PersistenceConfig, PersistenceOutcome, PersistentActor};
use fraktor_persistence_port::journal::WriterUuid;
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/persistence_stash_capacity.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Stash {
  configured: bool,
  capacity: u64,
  stashed: u64,
  overflowed: u64,
}

/// An actor that has not recovered yet, so that it keeps every command.
#[derive(Default)]
struct Recovering {
  actor: Option<PersistentActor<u64>>,
  capacity: u64,
  overflowed: u64,
}

impl Recovering {
  fn configure(&mut self, config: PersistenceConfig) {
    self.capacity = config.stash_capacity.into();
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
        },
        | other => panic!("not kept and not returned: {other:?}"),
      }
    }
  }
}

impl Driver for Recovering {
  type State = Stash;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    let mut config = PersistenceConfig::new("p1".into());
    match step.action_taken.as_str() {
      | "Init" => *self = Self::default(),
      | "UseDefault" => self.configure(config),
      | "Choose" => {
        // The type of the field decides which numbers it takes. With `u64`, zero would pass.
        if let Ok(chosen) = pick::<u64>(step, "capacity").try_into() {
          config.stash_capacity = chosen;
          self.configure(config);
        }
      },
      | "Arrive" => self.arrive(pick(step, "commands")),
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }
}

impl State<Recovering> for Stash {
  fn from_driver(driver: &Recovering) -> Result<Self> {
    Ok(Self {
      configured: driver.actor.is_some(),
      capacity: driver.capacity,
      stashed: driver.actor.as_ref().map_or(0, |actor| actor.stashed_len() as u64),
      overflowed: driver.overflowed,
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stash_capacity_replays_all_runs() {
  replay_mbt(SPEC, &[("defaultCapacityTest", 4), ("zeroIsRefusedTest", 5)], Recovering::default);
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
        // The actor is configured already, so that the run goes on with it.
        ("    .then(choose(1))\n", ""),
      ],
      violates: ("zeroIsRefused", "choose"),
      diverges: "zeroIsRefusedTest step 1 Choose.configured: expected true, got false",
    },
    Mutant {
      name: "BugOverflowTooEarly",
      run: "zeroIsRefusedTest",
      edits: &[("val room = capacity - stashed", "val room = capacity - stashed - 1")],
      violates: ("onlyFullStashOverflows", "arrive"),
      diverges: "zeroIsRefusedTest step 3 Arrive.overflowed: expected 1, got 0",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Recovering::default);
}
