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

//! Replays the creation traces of the serialization extension.

mod serialization_support {
  mod startup_replay;

  pub(super) use startup_replay::StartupReplay;
}

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, setup::ActorSystemSetup};
use itf::from_str;
use serde::Deserialize;
use serialization_support::StartupReplay;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Absent,
  Creating,
  Ready,
  Failed,
  Unwound,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Failure {
  #[serde(rename = "NoFailure")]
  None,
  DuplicateId,
  Reentry,
  FactoryMissing,
  FactoryPanic,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Reply {
  NoLookup,
  Found,
  RetainedReentry,
}

#[derive(Debug, Deserialize, Eq, PartialEq)]
struct Snapshot {
  phase: Phase,
  owner: u8,
  failure: Failure,
  reply: Reply,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  state: Snapshot,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Action {
  Init,
  Start,
  Claim(u8),
  Reenter,
  Finish,
  Missing,
  Panic,
  Lookup,
}

impl Action {
  fn parse(action: &str) -> Self {
    match action {
      | "init" => Self::Init,
      | "startCreation" => Self::Start,
      | "registerSerializer(1)" => Self::Claim(1),
      | "registerSerializer(2)" => Self::Claim(2),
      | "factoryAccessesExtension" => Self::Reenter,
      | "finishCreation" => Self::Finish,
      | "failCreation" => Self::Missing,
      | "factoryPanics" => Self::Panic,
      | "lookup" => Self::Lookup,
      | _ => panic!("unknown Quint action {action}"),
    }
  }
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  two_aliases_same_instance_test: Vec<Step>,
  duplicate_id_test: Vec<Step>,
  reentrant_factory_test: Vec<Step>,
  missing_factory_test: Vec<Step>,
  panicked_factory_test: Vec<Step>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<Step>); 5] {
    [
      ("twoAliasesSameInstanceTest", self.two_aliases_same_instance_test),
      ("duplicateIdTest", self.duplicate_id_test),
      ("reentrantFactoryTest", self.reentrant_factory_test),
      ("missingFactoryTest", self.missing_factory_test),
      ("panickedFactoryTest", self.panicked_factory_test),
    ]
  }
}

fn replay(steps: &[Step]) -> Result<(), String> {
  assert!(!steps.is_empty(), "every replay needs a trace");
  let actions = steps.iter().map(|step| Action::parse(&step.action)).collect::<Vec<_>>();
  let mut replay = StartupReplay::run(&actions, start_system);
  for (action, step) in actions.into_iter().zip(steps) {
    let actual = replay.observe(action);
    if actual != step.state {
      return Err(format!("{}: Rust {actual:?}, Quint {:?}", step.action, step.state));
    }
  }
  Ok(())
}

fn start_system(setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup("SerializationMBT", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn serialization_extension_replays_positive_runs() {
  let fixture: Traces = from_str(include_str!("serialization_extension_creation_traces.json")).unwrap();
  for (run, steps) in fixture.runs() {
    replay(&steps).unwrap_or_else(|difference| panic!("{run}: {difference}"));
  }
}

#[test]
fn serialization_extension_rejects_mutated_runs() {
  let duplicate: Traces =
    from_str(include_str!("serialization_extension_creation_overwrite_duplicate_traces.json")).unwrap();
  let reentry: Traces =
    from_str(include_str!("serialization_extension_creation_publish_after_reentry_traces.json")).unwrap();
  for (steps, action, mutant_result) in [
    (duplicate.duplicate_id_test, "registerSerializer(2)", "phase: Creating"),
    (reentry.reentrant_factory_test, "factoryAccessesExtension", "phase: Ready"),
  ] {
    let mismatch = replay(&steps).expect_err("the mutant must diverge from ActorSystem");
    assert!(mismatch.starts_with(action), "{mismatch}");
    assert!(mismatch.contains("phase: Failed") && mismatch.contains(mutant_result), "{mismatch}");
  }
}
