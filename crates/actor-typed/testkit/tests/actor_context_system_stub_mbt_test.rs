// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! MBT replay of `crates/actor-typed/kernel/specs/interface/actor_context_system_stub_contract.qnt`
//! (#1363) against `ActorContext::system` and `ActorSystemStub`.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  system_name: String,
  address_protocol: String,
  address_system: String,
  address_local: bool,
  guardian_path: String,
  terminated: bool,
  actor_alive: bool,
  child_spawned: bool,
  last_observed_protocol: String,
  last_observed_system: String,
  last_observed_terminated: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  system_name: String,
  address_protocol: String,
  address_system: String,
  address_local: bool,
  guardian_path: String,
  terminated: bool,
  actor_alive: bool,
  child_spawned: bool,
  last_observed_protocol: String,
  last_observed_system: String,
  last_observed_terminated: bool,
}

impl Frame {
  fn expected_snapshot(&self) -> Snapshot {
    Snapshot {
      system_name: self.system_name.clone(),
      address_protocol: self.address_protocol.clone(),
      address_system: self.address_system.clone(),
      address_local: self.address_local,
      guardian_path: self.guardian_path.clone(),
      terminated: self.terminated,
      actor_alive: self.actor_alive,
      child_spawned: self.child_spawned,
      last_observed_protocol: self.last_observed_protocol.clone(),
      last_observed_system: self.last_observed_system.clone(),
      last_observed_terminated: self.last_observed_terminated,
    }
  }
}

#[derive(Clone, Debug)]
enum Command {
  ReadSystem,
  SpawnChildAndReadSystem,
  Stop,
}

struct Observation {
  protocol: String,
  system: String,
  terminated: bool,
}

struct ReplayHarness {
  kit: BehaviorTestKit<Command>,
  last_observed: Arc<Mutex<Observation>>,
  child_spawned: bool,
}

impl ReplayHarness {
  fn new() -> Self {
    let last_observed = Arc::new(Mutex::new(Observation {
      protocol: String::from("fraktor"),
      system: String::from("StubbedActorContext"),
      terminated: false,
    }));
    let observed_for_parent = Arc::clone(&last_observed);
    let behavior: Behavior<Command> =
      Behaviors::receive(move |ctx: &mut dyn ActorContext<Command>, cmd: Command| match cmd {
        | Command::ReadSystem => {
          let sys = ctx.system();
          let addr = sys.address();
          let mut slot = observed_for_parent.lock().expect("lock observation");
          slot.protocol = addr.protocol().to_owned();
          slot.system = addr.system().to_owned();
          slot.terminated = sys.is_terminated();
          Behaviors::same()
        },
        | Command::SpawnChildAndReadSystem => {
          let observed_for_child = Arc::clone(&observed_for_parent);
          let child = Behaviors::setup(move |child_ctx: &mut dyn ActorContext<()>| {
            let sys = child_ctx.system();
            let addr = sys.address();
            let mut slot = observed_for_child.lock().expect("lock observation");
            slot.protocol = addr.protocol().to_owned();
            slot.system = addr.system().to_owned();
            slot.terminated = sys.is_terminated();
            Behaviors::empty()
          });
          let _child_ref = ctx.spawn(child, "child");
          Behaviors::same()
        },
        | Command::Stop => Behaviors::stopped(),
      });
    Self { kit: BehaviorTestKit::new(behavior), last_observed, child_spawned: false }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "readSystemFromContext" => {
        if self.kit.is_alive() {
          self.kit.run(Command::ReadSystem);
        } else {
          let ctx: &dyn ActorContext<Command> = self.kit.context();
          let sys = ctx.system();
          let addr = sys.address();
          let mut slot = self.last_observed.lock().expect("lock observation");
          slot.protocol = addr.protocol().to_owned();
          slot.system = addr.system().to_owned();
          slot.terminated = sys.is_terminated();
        }
      },
      | "spawnChildAndReadSystem" => {
        self.kit.run(Command::SpawnChildAndReadSystem);
        self.child_spawned = true;
      },
      | "terminateSystem" => {
        self.kit.context().system().terminate();
      },
      | "closeSystem" => {
        self.kit.context().system().close();
      },
      | "stopActor" => {
        self.kit.run(Command::Stop);
      },
      | other => panic!("unknown action {other}"),
    }
  }

  fn snapshot(&self) -> Snapshot {
    let ctx: &dyn ActorContext<Command> = self.kit.context();
    let sys = ctx.system();
    let addr = sys.address();
    let observed = self.last_observed.lock().expect("lock observation");
    Snapshot {
      system_name: sys.name().to_owned(),
      address_protocol: addr.protocol().to_owned(),
      address_system: addr.system().to_owned(),
      address_local: addr.has_local_scope(),
      guardian_path: sys.path().to_string_without_address(),
      terminated: sys.is_terminated(),
      actor_alive: self.kit.is_alive(),
      child_spawned: self.child_spawned,
      last_observed_protocol: observed.protocol.clone(),
      last_observed_system: observed.system.clone(),
      last_observed_terminated: observed.terminated,
    }
  }
}

#[derive(Debug)]
struct Mismatch {
  run_name: String,
  step_idx: usize,
  action: String,
  expected: Snapshot,
  actual: Snapshot,
}

fn replay_fixture(json: &str) -> Result<(), Box<Mismatch>> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid trace json");
  for (run_name, frames) in runs {
    let mut harness = ReplayHarness::new();
    for (step_idx, frame) in frames.iter().enumerate() {
      harness.apply(&frame.action);
      let actual = harness.snapshot();
      let expected = frame.expected_snapshot();
      if actual != expected {
        return Err(Box::new(Mismatch { run_name, step_idx, action: frame.action.clone(), expected, actual }));
      }
    }
  }
  Ok(())
}

#[test]
fn actor_context_system_stub_replays_the_runs() {
  let traces = include_str!("actor_context_system_stub_traces.json");
  if let Err(err) = replay_fixture(traces) {
    panic!(
      "clean trace replay failed at {} step {} ({}): expected {:?}, got {:?}",
      err.run_name, err.step_idx, err.action, err.expected, err.actual
    );
  }
}

#[test]
fn actor_context_system_stub_rejects_wrong_protocol() {
  let traces = include_str!("actor_context_system_stub_wrong_protocol_traces.json");
  let mismatch = replay_fixture(traces).expect_err("mutant wrong_protocol must be rejected by real implementation");
  assert_eq!(mismatch.action, "init");
  assert_eq!(mismatch.expected.address_protocol, "akka");
  assert_eq!(mismatch.actual.address_protocol, "fraktor");
}

#[test]
fn actor_context_system_stub_rejects_clears_address_on_terminate() {
  let traces = include_str!("actor_context_system_stub_clears_address_on_terminate_traces.json");
  let mismatch =
    replay_fixture(traces).expect_err("mutant clears_address_on_terminate must be rejected by real implementation");
  assert_eq!(mismatch.action, "terminateSystem");
  assert_eq!(mismatch.expected.address_system, "");
  assert_eq!(mismatch.actual.address_system, "StubbedActorContext");
}

#[test]
fn actor_context_system_stub_rejects_reverts_terminated_on_close() {
  let traces = include_str!("actor_context_system_stub_reverts_terminated_on_close_traces.json");
  let mismatch =
    replay_fixture(traces).expect_err("mutant reverts_terminated_on_close must be rejected by real implementation");
  assert_eq!(mismatch.action, "closeSystem");
  assert!(!mismatch.expected.terminated);
  assert!(mismatch.actual.terminated);
}

#[test]
fn spawned_child_shares_parent_actor_system_stub_termination_state() {
  let mut harness = ReplayHarness::new();
  harness.apply("terminateSystem");
  harness.apply("spawnChildAndReadSystem");
  let snapshot = harness.snapshot();
  assert!(snapshot.terminated);
  assert!(snapshot.child_spawned);
  assert!(snapshot.last_observed_terminated);
  assert_eq!(snapshot.last_observed_protocol, "fraktor");
  assert_eq!(snapshot.last_observed_system, "StubbedActorContext");
}
