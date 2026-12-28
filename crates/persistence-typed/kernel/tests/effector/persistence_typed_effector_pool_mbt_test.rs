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

//! Replays `persistence_typed_effector.qnt` against an aggregate that runs on the threads of the default
//! dispatcher. Nobody drives the system, so a forgotten wake-up stops a replay.

use std::{
  fmt,
  result::Result as StdResult,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
  aggregate_fixture::{
    recovering_in, supervised, Answer, Command, Entry, HeldJournal, Log, Watched, HELD_JOURNAL_PLUGIN,
  },
  four_phase_host::system_on_threads,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, ReplayDriver},
  persistence_typed_effector_mbt_test::{command, fire_twice},
};

const SPEC: &str = "specs/interface/persistence_typed_effector_contract.qnt";
const PATIENCE: Duration = Duration::from_secs(10);

/// What the aggregate did. Lost commands and the end of the aggregate are left to the replay that drives
/// its system by hand.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  log: Vec<Entry>,
  journal: Vec<u64>,
  held: Vec<u64>,
}

/// Reads [`Seen`] again each time it is serialized, because the aggregate goes on meanwhile.
struct Live(Box<dyn Fn() -> Seen>);

impl PartialEq for Live {
  fn eq(&self, other: &Self) -> bool {
    (self.0)() == (other.0)()
  }
}

impl fmt::Debug for Live {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.0)().fmt(f)
  }
}

impl Serialize for Live {
  fn serialize<S: Serializer>(&self, serializer: S) -> StdResult<S::Ok, S::Error> {
    (self.0)().serialize(serializer)
  }
}

impl<'de> Deserialize<'de> for Live {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
    let seen = Seen::deserialize(deserializer)?;
    Ok(Self(Box::new(move || seen.clone())))
  }
}

/// The aggregate is the guardian of its system.
struct Pooled {
  system: ActorSystem<Command>,
  journal: HeldJournal,
  log: Log,
  sent: u64,
}

impl Pooled {
  fn start() -> Self {
    let (journal, log) = (HeldJournal::default(), Log::default());
    let aggregate = recovering_in(&log, &Watched::default(), supervised);
    let journal_for_plugin = journal.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let journal = journal_for_plugin.clone();
      Ok(AsyncWriteJournal::props(move || journal.clone()))
    });
    let persistence =
      PersistenceSetup::new().with_plugin(HELD_JOURNAL_PLUGIN, plugin).with_default_journal(HELD_JOURNAL_PLUGIN);
    let system = system_on_threads(aggregate, "PooledEffectorMbt", persistence);
    Self { system, journal, log, sent: 0 }
  }

  /// Answers the next journal call once the store actor has made it.
  fn answer(&self, answer: Answer) {
    let deadline = Instant::now() + dilated(PATIENCE);
    while !self.journal.is_waiting() {
      assert!(Instant::now() < deadline, "no journal call arrived for {answer:?}");
      thread::yield_now();
    }
    self.journal.answer(answer);
  }
}

impl Drop for Pooled {
  fn drop(&mut self) {
    drop(self.system.terminate());
  }
}

impl ReplayDriver for Pooled {
  const PATIENCE: Option<Duration> = Some(PATIENCE);
}

impl ItfReplayDriver for Pooled {
  type State = Live;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {},
      | "Send" => {
        self.sent += 1;
        self.system.tell(command(&pick::<String>(step, "kind"), self.sent));
      },
      | "Recover" | "Store" => self.answer(Answer::Accept),
      | "FailStored" => self.answer(Answer::FailStored),
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let (journal, log) = (self.journal.clone(), self.log.clone());
    Ok(Live(Box::new(move || Seen {
      log: log.entries.lock().expect("log").clone(),
      journal: journal.stored_ids(),
      held: log.held.lock().expect("held").clone(),
    })))
  }
}

impl Driver for Pooled {
  type State = Live;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl State<Pooled> for Live {
  fn from_driver(driver: &Pooled) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_on_threads_replays_runs() {
  let runs = [("waitDuringRecoveryTest", 6), ("waitDuringWriteTest", 7), ("chainTest", 6), ("failAfterStoringTest", 5)];
  replay_mbt(SPEC, &runs, Pooled::start);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_on_threads_rejects_broken_trace() {
  assert_rejects_mutants(SPEC, &[fire_twice()], Pooled::start);
}
