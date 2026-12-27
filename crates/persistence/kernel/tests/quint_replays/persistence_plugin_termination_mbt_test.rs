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

//! Observe actual storage entry, return and actor system shutdown for both plugin protocols.

use std::{
  collections::BTreeMap,
  sync::{
    mpsc::{channel, Receiver},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  setup::{ActorSystemSetup, ClockSetup},
};
use fraktor_persistence_kernel::extension::Persistence;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::gated_store::{submit, GatedStore};
use crate::{
  manual_system::{HandClock, ManualBoundary},
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
};

const SPEC: &str = "specs/interface/persistence_plugin_termination_contract.qnt";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Running,
  StoppingUser,
  DrainingPlugins,
  Terminated,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Status {
  Idle,
  Queued,
  Started,
  Completed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  calls: BTreeMap<u64, Status>,
  submitted_order: Vec<u64>,
  started_order: Vec<u64>,
}

struct Shutdown {
  system: ActorSystem,
  plugin: ActorRef,
  snapshot: bool,
  store: GatedStore,
  entries: Receiver<u64>,
  returns: Receiver<u64>,
  seen: Observed,
}

impl Shutdown {
  fn new(snapshot: bool) -> Self {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let store = GatedStore::new(started, finished);
    let clock = ClockSetup::new(Arc::new(HandClock::default()));
    let setup = ActorSystemSetup::empty().with_setup(store.setup()).with_setup(clock);
    let mut system = ActorSystem::with_setup("PluginShutdown", Arc::new(ManualBoundary::new()), setup);
    let plugins = Persistence::get(&system.downgrade()).expect("extension");
    let plugin = if snapshot { plugins.snapshot_store_for("snapshots") } else { plugins.journal_for("journal") };
    system.run_until_idle();
    let seen = Observed {
      phase: Phase::Running,
      calls: BTreeMap::from([(1, Status::Idle), (2, Status::Idle)]),
      submitted_order: Vec::new(),
      started_order: Vec::new(),
    };
    Self { system, plugin: plugin.expect("plugin"), snapshot, store, entries, returns, seen }
  }

  fn observe_entry(&mut self) {
    loop {
      if let Ok(id) = self.entries.try_recv() {
        self.seen.started_order.push(id);
        self.seen.calls.insert(id, Status::Started);
        return;
      }
      assert!(self.system.run_one(), "no runnable turn for the queued request");
    }
  }

  fn complete(&mut self, id: u64) {
    self.store.release(id, true);
    let ended = loop {
      if let Ok(ended) = self.returns.try_recv() {
        break ended;
      }
      assert!(self.system.run_one(), "no runnable turn for the released call");
    };
    self.seen.calls.insert(ended, Status::Completed);
  }
}

impl Drop for Shutdown {
  fn drop(&mut self) {
    // A negative control ends at the first mismatch with calls still parked.
    if !self.system.when_terminated().is_completed() {
      for &id in self.seen.calls.keys() {
        self.store.release(id, true);
      }
      drop(self.system.terminate());
      self.system.run_until_idle();
    }
  }
}

impl ReplayDriver for Shutdown {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "SubmitCall" => {
        let id = pick(step, "id");
        submit(&self.plugin, id, self.snapshot);
        self.seen.submitted_order.push(id);
        self.seen.calls.insert(id, Status::Queued);
      },
      | "StartCall" => self.observe_entry(),
      | "RejectLateCall" => {
        submit(&self.plugin, pick(step, "id"), self.snapshot);
        self.system.run_until_idle();
        for id in self.entries.try_iter() {
          self.seen.started_order.push(id);
          self.seen.calls.insert(id, Status::Started);
        }
      },
      | "CompleteCall" => self.complete(pick(step, "id")),
      | "RequestSystemTerminate" => {
        drop(self.system.terminate());
        self.seen.phase = Phase::StoppingUser;
      },
      | "BeginPluginDrain" => {
        self.system.run_until_idle();
        assert!(self.system.is_actor_terminated(&self.system.guardian()), "user guardian still running");
        self.seen.phase = Phase::DrainingPlugins;
      },
      | "FinishSystemTerminate" => {
        self.system.run_until_idle();
        assert!(self.system.when_terminated().is_completed(), "termination has not resolved");
        self.seen.phase = Phase::Terminated;
      },
      | action => panic!("unexpected {action}"),
    }
    if self.system.when_terminated().is_completed() {
      self.seen.phase = Phase::Terminated;
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.seen.clone())
  }
}

impl Driver for Shutdown {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Shutdown> for Observed {
  fn from_driver(driver: &Shutdown) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or cached traces"]
fn termination_matches_quint() {
  for snapshot in [false, true] {
    replay_mbt(SPEC, &[("drainTest", 10), ("oneOpenTest", 10), ("closedAdmissionTest", 8)], || Shutdown::new(snapshot));
  }
}

#[test]
#[ignore = "requires Quint or cached traces"]
fn termination_rejects_mutants() {
  let cases = [
    (
      "earlyShutdownTest",
      r#"step 4 BeginPluginDrain.phase: expected {"tag":"Terminated"}, got {"tag":"DrainingPlugins"}"#,
    ),
    (
      "reversedStartTest",
      r#"step 3 StartCall.calls: expected {"1":{"tag":"Queued"},"2":{"tag":"Started"}}, got {"1":{"tag":"Started"},"2":{"tag":"Queued"}}"#,
    ),
  ];
  for snapshot in [false, true] {
    assert_rejects_run_mutants(SPEC, &cases, || Shutdown::new(snapshot));
  }
}
